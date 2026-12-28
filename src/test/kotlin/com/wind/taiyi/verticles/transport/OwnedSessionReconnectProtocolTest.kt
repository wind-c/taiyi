package com.wind.taiyi.verticles.transport

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.chain.DurablePublishContext
import com.wind.taiyi.chain.DurablePublishHandler
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.HandlerPosition
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.SubscriberDisconnectedException
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.RateLimitConfig
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.InboundQos2State
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.ReleasedPublication
import com.wind.taiyi.storage.RetainedReplayPage
import com.wind.taiyi.storage.SessionConnectClaim
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.PublishAclRule
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.MetricsCollector
import com.wind.taiyi.utils.MqttPropertyWrapper.getPublicationExpiryInterval
import com.wind.taiyi.support.collectRetainedPages
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.ruleengine.RuleFactory
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.transport.handler.connect.ConnectMessage
import com.wind.taiyi.verticles.sharding.ClusterEventListener
import com.wind.taiyi.verticles.sharding.ClusterNodeIdentity
import com.wind.taiyi.verticles.sharding.SubscriptionShardingVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Promise
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.eventbus.EventBus
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.coroutineScope
import kotlinx.coroutines.channels.Channel
import kotlinx.coroutines.delay
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotEquals
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import org.mockito.Mockito
import org.mockito.kotlin.any
import org.mockito.kotlin.anyOrNull
import org.mockito.kotlin.argThat
import org.mockito.kotlin.doAnswer
import org.mockito.kotlin.doReturn
import org.mockito.kotlin.eq
import org.mockito.kotlin.isNull
import org.mockito.kotlin.spy
import org.mockito.kotlin.whenever
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketException
import java.net.SocketTimeoutException
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class OwnedSessionReconnectProtocolTest {
    @TempDir
    lateinit var workDirectory: Path

    @ParameterizedTest
    @ValueSource(strings = ["zero", "duplicate", "masked-zero"])
    fun `MQTT5 TCP rejects invalid receive maximum before connection admission or owner replacement`(scenario: String) =
        withBroker(spyOwnedStorage = true, spyClientManager = true) {
            val clientId = "invalid-receive-maximum-$scenario"
            val current = connect(clientId, 5).first
            val currentOwner = owner(clientId)
            val manager = Application.clientManager
            val sessions = storage.ownedSessionStorage
            val admissionsBefore = Mockito.mockingDetails(manager).invocations.count {
                it.method.name == "tryAcquireConnection"
            }
            val preparationsBefore = Mockito.mockingDetails(sessions).invocations.count {
                it.method.name == "beginConnect"
            }
            val enteredConnect = AtomicInteger()
            val firstHandler = ConnectEntryProbe(enteredConnect)
            val registry = Application.handlerRegistry
            registry.register(MessageType.CONNECT, firstHandler, HandlerPosition.FIRST)
            try {
                val properties = when (scenario) {
                    "zero" -> byteArrayOf(0x21, 0, 0)
                    "duplicate" -> byteArrayOf(0x21, 0, 1, 0x21, 0, 1)
                    "masked-zero" -> byteArrayOf(0x21, 0, 0, 0x21, 0, 1)
                    else -> error("Unknown Receive Maximum scenario: $scenario")
                }
                runInterruptible(Dispatchers.IO) {
                    val invalid = Socket("127.0.0.1", port).apply { soTimeout = 5_000 }
                    peers.add(invalid)
                    invalid.getOutputStream().apply {
                        write(mqtt5ConnectPacket(clientId, properties))
                        flush()
                    }
                    try {
                        assertEquals(-1, invalid.getInputStream().read(),
                            "An invalid CONNECT must close before CONNACK or any other application response")
                    } catch (reset: SocketException) {
                        assertFalse(invalid.isClosed, "Local socket cleanup must not satisfy remote rejection")
                        assertTrue(reset.message.orEmpty().contains("reset", ignoreCase = true) ||
                            reset.message.orEmpty().contains("forcibly closed", ignoreCase = true),
                            "Only a real remote connection reset can satisfy rejection: ${reset.message}")
                    }
                }
                assertEquals(admissionsBefore, Mockito.mockingDetails(manager).invocations.count {
                    it.method.name == "tryAcquireConnection"
                }, "An invalid CONNECT must not enter the application endpoint admission callback")
                assertEquals(preparationsBefore, Mockito.mockingDetails(sessions).invocations.count {
                    it.method.name == "beginConnect"
                }, "An invalid CONNECT must not begin preparing a replacement session")
                assertEquals(0, enteredConnect.get(), "The CONNECT chain must not run before rejection")
                assertEquals(currentOwner, owner(clientId), "Invalid properties must not replace the current owner")
                runInterruptible(Dispatchers.IO) {
                    current.writePacket(0xC0, byteArrayOf())
                    val pingresp = current.readPacket()
                    assertEquals(0xD0, pingresp.first,
                        "The original connection must remain usable after rejecting its invalid replacement")
                    assertEquals(0, pingresp.second.size)
                }
                connect("healthy-after-invalid-$scenario", 5)
            } finally {
                registry.unregister(MessageType.CONNECT, firstHandler)
            }
        }

    @Test
    fun `MQTT5 TCP preserves fragmented CONNECT properties and coalesced PINGREQ`() = withBroker {
        val clientId = "fragmented-receive-maximum"
        val prepared = CompletableDeferred<Unit>()
        val ready = ConnectCompletionProbe(clientId, prepared)
        val registry = Application.handlerRegistry
        registry.register(MessageType.CONNECT, ready, HandlerPosition.LAST)
        try {
            val properties = encode {
                writeByte(0x21); writeShort(1)
                writeByte(0x26); writeUTF("repeat"); writeUTF("literal ! ".repeat(16))
                writeByte(0x26); writeUTF("repeat"); writeUTF("another ! value")
            }
            assertTrue(properties.size in 128..16_383, "The positive control must use a multibyte property length")
            runInterruptible(Dispatchers.IO) {
                val peer = Socket("127.0.0.1", port).apply { soTimeout = 5_000 }
                peers.add(peer)
                val connect = mqtt5ConnectPacket(clientId, properties)
                val output = peer.getOutputStream()
                // Both lengths have two bytes. Split the fixed header, Remaining Length,
                // Property Length and the two-byte Receive Maximum across separate writes.
                var offset = 0
                for (end in listOf(1, 2, 13, 14, 16, 17)) {
                    output.write(connect, offset, end - offset)
                    output.flush()
                    offset = end
                }
                output.write(connect.copyOfRange(offset, connect.size) + packet(0xC0, byteArrayOf()))
                output.flush()
                val connack = peer.readPacket()
                assertEquals(0x20, connack.first)
                assertEquals(0, connack.second[1].toInt(), "Valid duplicate User Properties must remain accepted")
                val pingresp = peer.readPacket()
                assertEquals(0xD0, pingresp.first)
                assertEquals(0, pingresp.second.size, "Bytes coalesced after CONNECT must reach the MQTT processor")
            }
            withTimeout(5_000) { prepared.await() }
            assertEquals(clientId, owner(clientId).clientId)
        } finally {
            registry.unregister(MessageType.CONNECT, ready)
        }
    }

    @Test
    fun `MQTT5 TCP accepts the advertised Topic Alias limit and keeps aliases on their source connection`() =
        withBroker(maxTopicAlias = 2) {
            val topic = "alias/events"
            val subscriber = connect("alias-subscriber", 5).first
            subscribe(subscriber, topic, 5)
            val clientId = "alias-publisher"
            val publisher = connect(clientId, 5, expectedTopicAliasMaximum = 2).first

            runInterruptible(Dispatchers.IO) {
                publisher.publishWithTopicAlias(0x32, 41, topic, 2, "mapped")
                publisher.readMqtt5Acknowledgement(0x40, 41)
                subscriber.readTopicAliasDelivery(topic, "mapped")

                publisher.publishWithTopicAlias(0x34, 42, "", 2, "reused")
                publisher.readMqtt5Acknowledgement(0x50, 42)
                publisher.writePacket(0x62, encode { writeShort(42) })
                publisher.readMqtt5Acknowledgement(0x70, 42)
                subscriber.readTopicAliasDelivery(topic, "reused")
            }

            disconnect(publisher, owner(clientId))
            val (replacement, sessionPresent) = connect(clientId, 5)
            assertTrue(sessionPresent)
            runInterruptible(Dispatchers.IO) {
                replacement.publishWithTopicAlias(0x32, 43, "", 2, "stale alias")
                replacement.readMqtt5Disconnect(0x82)
            }
        }

    @Test
    fun `MQTT5 TCP rejects zero and above-limit Topic Alias with DISCONNECT`() = withBroker(maxTopicAlias = 2) {
        val zero = connect("zero-topic-alias", 5).first
        val clientId = "above-limit-topic-alias"
        val aboveLimit = connect(clientId, 5).first
        runInterruptible(Dispatchers.IO) {
            zero.publishWithTopicAlias(0x32, 44, "alias/events", 0, "invalid zero")
            zero.readMqtt5Disconnect(0x94)

            aboveLimit.publishWithTopicAlias(0x34, 45, "alias/events", 3, "invalid range")
            aboveLimit.readMqtt5Disconnect(0x94)
        }

        assertTrue(connect(clientId, 5).second)
        val current = owner(clientId)
        runInterruptible(Dispatchers.IO) {
            assertNull(storage.ownedSessionStorage.getInboundQos2Receipt(current, 45))
        }
    }

    @Test
    fun `MQTT5 TCP rejects an invalid Topic Alias when a QoS2 receipt is already waiting`() =
        withBroker(maxTopicAlias = 2) {
            val clientId = "qos2-waiting-topic-alias"
            val publisher = connect(clientId, 5).first
            val current = owner(clientId)
            val sessions = storage.ownedSessionStorage
            val exchangeId = runInterruptible(Dispatchers.IO) {
                publisher.publishWithTopicAlias(0x34, 47, "alias/events", 2, "original")
                publisher.readMqtt5Acknowledgement(0x50, 47)
                requireNotNull(sessions.getInboundQos2Receipt(current, 47)).exchangeId
            }

            runInterruptible(Dispatchers.IO) {
                publisher.publishWithTopicAlias(0x3C, 47, "alias/events", 3, "invalid retransmission")
                publisher.readMqtt5Disconnect(0x94)
            }
            assertTrue(connect(clientId, 5).second)
            val replacement = owner(clientId)
            runInterruptible(Dispatchers.IO) {
                val receipt = requireNotNull(sessions.getInboundQos2Receipt(replacement, 47))
                assertEquals(exchangeId, receipt.exchangeId)
                assertEquals(InboundQos2State.WAITING, receipt.state)
                assertEquals("original", requireNotNull(receipt.publication).payload.decodeToString())
            }
        }

    @Test
    fun `MQTT5 TCP advertises and enforces disabled Topic Alias`() = withBroker(maxTopicAlias = 0) {
        val publisher = connect("disabled-topic-alias", 5, expectedTopicAliasMaximum = 0).first
        runInterruptible(Dispatchers.IO) {
            publisher.publishWithTopicAlias(0x32, 46, "alias/events", 1, "invalid when disabled")
            publisher.readMqtt5Disconnect(0x94)
        }
    }

    @ParameterizedTest
    @CsvSource(
        "0, Topic Alias", "1, Content Type", "2, Topic Alias", "2, Content Type",
        "1, Payload Format Indicator", "1, Message Expiry Interval", "1, Response Topic", "1, Correlation Data"
    )
    fun `MQTT5 TCP rejects a duplicate PUBLISH singleton property before processing coalesced packets`(
        qos: Int,
        property: String
    ) = withBroker(maxTopicAlias = 2) {
        val clientId = "duplicate-publish-property"
        val publisher = connect(clientId, 5).first
        val packetId = 52
        val properties = encode {
            when (property) {
                "Topic Alias" -> {
                    writeByte(0x23)
                    writeShort(1)
                    writeByte(0x23)
                    writeShort(2)
                }
                "Content Type" -> {
                    writeByte(0x03)
                    writeUTF("text/plain")
                    writeByte(0x03)
                    writeUTF("application/json")
                }
                "Payload Format Indicator" -> write(byteArrayOf(0x01, 0, 0x01, 1))
                "Message Expiry Interval" -> {
                    writeByte(0x02)
                    writeInt(60)
                    writeByte(0x02)
                    writeInt(120)
                }
                "Response Topic" -> {
                    writeByte(0x08)
                    writeUTF("response/first")
                    writeByte(0x08)
                    writeUTF("response/second")
                }
                "Correlation Data" -> write(byteArrayOf(0x09, 0, 1, 10, 0x09, 0, 1, 20))
                else -> error("Unknown PUBLISH property: $property")
            }
        }
        runInterruptible(Dispatchers.IO) {
            val publish = packet(0x30 or (qos shl 1), encode {
                writeUTF("properties/events")
                if (qos > 0) writeShort(packetId)
                writeVariableInteger(properties.size)
                write(properties)
                writeByte('x'.code)
            })
            publisher.getOutputStream().apply {
                write(publish + packet(0xC0, byteArrayOf()))
                flush()
            }
            publisher.readMqtt5Disconnect(0x82)
        }
        if (qos == 2) {
            assertTrue(connect(clientId, 5).second)
            val replacement = owner(clientId)
            runInterruptible(Dispatchers.IO) {
                assertNull(storage.ownedSessionStorage.getInboundQos2Receipt(replacement, packetId))
            }
        }
    }

    @Test
    fun `MQTT5 TCP PUBLISH preserves valid payload format and response topic properties`() = withBroker {
        val topic = "properties/publish/valid"
        val subscriber = connect("publish-properties-subscriber", 5).first
        subscribe(subscriber, topic, 5)
        val publisher = connect("publish-properties-publisher", 5).first
        val responseTopic = "/properties/publish/response topic"

        runInterruptible(Dispatchers.IO) {
            val properties = encode {
                writeByte(0x01)
                writeByte(1)
                writeByte(0x08)
                writeUTF(responseTopic)
            }
            publisher.writePacket(0x32, mqtt5Qos1Or2PublishBody(53, topic, properties, "payload"))
            publisher.readMqtt5Acknowledgement(0x40, 53)

            val delivery = subscriber.readPacket()
            assertEquals(0x32, delivery.first)
            val body = DataInputStream(delivery.second.inputStream())
            assertEquals(topic, body.readUTF())
            val deliveredId = body.readUnsignedShort()
            val propertyBytes = ByteArray(body.readVariableInteger()).also(body::readFully)
            val attributes = DataInputStream(propertyBytes.inputStream())
            val delivered = buildMap {
                while (attributes.available() > 0) {
                    val propertyId = attributes.readVariableInteger()
                    put(propertyId, when (propertyId) {
                        0x01 -> attributes.readUnsignedByte()
                        0x08 -> attributes.readUTF()
                        0x0B -> attributes.readVariableInteger()
                        else -> error("Unexpected downstream PUBLISH property $propertyId")
                    })
                }
            }
            assertEquals(mapOf(0x01 to 1, 0x08 to responseTopic, 0x0B to 17), delivered)
            assertEquals("payload", body.readAllBytes().decodeToString())
            subscriber.writePacket(0x40, encode { writeShort(deliveredId) })
        }
    }

    @ParameterizedTest
    @CsvSource(
        "subscription-identifier, 130", "invalid-format, 130", "empty-response-topic, 130",
        "wildcard-response-topic, 130", "invalid-content-type, 129", "disallowed-property, 129",
        "unknown-property, 129", "non-shortest-property-id, 129"
    )
    fun `MQTT5 TCP PUBLISH rejects invalid property values before storing QoS2 receipts`(
        scenario: String,
        disconnectReason: Int
    ) = withBroker {
        val clientId = "publish-property-$scenario"
        val publisher = connect(clientId, 5).first
        val packetId = 53
        val properties = when (scenario) {
            "subscription-identifier" -> byteArrayOf(0x0B, 1)
            "invalid-format" -> byteArrayOf(0x01, 2)
            "empty-response-topic" -> byteArrayOf(0x08, 0, 0)
            "wildcard-response-topic" -> encode {
                writeByte(0x08)
                writeUTF("properties/+/response")
            }
            "invalid-content-type" -> byteArrayOf(0x03, 0, 1, 0xFF.toByte())
            "disallowed-property" -> byteArrayOf(0x21, 0, 1) // Receive Maximum is legal on CONNECT.
            "unknown-property" -> byteArrayOf(0x7F)
            "non-shortest-property-id" -> byteArrayOf(0x81.toByte(), 0, 1)
            else -> error("Unknown PUBLISH property scenario: $scenario")
        }
        runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x34, mqtt5Qos1Or2PublishBody(packetId, "properties/publish/invalid",
                properties, "payload"))
            publisher.readMqtt5Disconnect(disconnectReason)
        }

        assertTrue(connect(clientId, 5).second)
        val replacement = owner(clientId)
        runInterruptible(Dispatchers.IO) {
            assertNull(storage.ownedSessionStorage.getInboundQos2Receipt(replacement, packetId))
        }
    }

    @Test
    fun `MQTT5 TCP Topic Alias resolves the topic for publication ACL and the rule engine`() =
        withBroker(maxTopicAlias = 2, checkAuthorization = true) {
            val clientId = "alias-acl-publisher"
            val allowedTopic = "alias/allowed"
            val ruleId = "alias-rule-bridge-${UUID.randomUUID()}"
            val events = Channel<JsonObject>(4)
            val consumer = eventBus.localConsumer<JsonObject>(EventBusAddress.RULE_ENGINE_EVENT) { event ->
                val body = event.body()
                if (body.getString("clientid") == clientId && body.getString("eventType") == "message.publish") {
                    events.trySend(body)
                }
                event.reply("accepted")
            }
            try {
                consumer.completion().coAwait()
                RuleFactory.create(RuleConfig(ruleId, "Alias rule bridge", "true", emptyList(),
                    conditionType = RuleConditionType.SCRIPT)).getOrThrow()
                runInterruptible(Dispatchers.IO) {
                    storage.publishAclStorage.saveAclRule(PublishAclRule(clientId, allowedTopic, true))
                }
                val publisher = connect(clientId, 5).first
                runInterruptible(Dispatchers.IO) {
                    publisher.publishWithTopicAlias(0x32, 48, "alias/denied", 1, "denied mapping")
                    publisher.readMqtt5Acknowledgement(0x40, 48, reason = 0x87)
                    publisher.publishWithTopicAlias(0x32, 49, "", 1, "denied reuse")
                    publisher.readMqtt5Acknowledgement(0x40, 49, reason = 0x87)

                    publisher.publishWithTopicAlias(0x32, 50, allowedTopic, 2, "allowed mapping")
                    publisher.readMqtt5Acknowledgement(0x40, 50)
                    publisher.publishWithTopicAlias(0x32, 51, "", 2, "allowed reuse")
                    publisher.readMqtt5Acknowledgement(0x40, 51)
                }
                // The same connection sends the allowed events after both denied publications.
                val published = withTimeout(5_000) { listOf(events.receive(), events.receive()) }
                assertEquals(listOf(allowedTopic to "allowed mapping", allowedTopic to "allowed reuse"),
                    published.map { it.getString("topic") to it.getBinary("payload").decodeToString() })
                assertTrue(events.tryReceive().isFailure)
            } finally {
                RuleFactory.remove(ruleId)
                consumer.unregister().coAwait()
                events.cancel()
            }
        }

    @Test
    fun `MQTT5 TCP SUBSCRIBE accepts boundary subscription identifiers and repeated User Properties`() = withBroker {
        val clientId = "subscribe-property-boundaries"
        val subscriber = connect(clientId, 5).first
        val filtersByIdentifier = mapOf(1 to "properties/subscribe/minimum", 268_435_455 to "properties/subscribe/maximum")
        runInterruptible(Dispatchers.IO) {
            filtersByIdentifier.entries.forEachIndexed { index, (identifier, filter) ->
                val properties = encode {
                    writeByte(0x0B)
                    writeVariableInteger(identifier)
                    for (value in listOf("first", "second")) {
                        writeByte(0x26)
                        writeUTF("label")
                        writeUTF(value)
                    }
                }
                val packetId = index + 1
                subscriber.writePacket(0x82, mqtt5SubscribeBody(packetId, filter, properties))
                val suback = subscriber.readPacket()
                assertEquals(0x90, suback.first)
                val body = DataInputStream(suback.second.inputStream())
                assertEquals(packetId, body.readUnsignedShort())
                body.skipNBytes(body.readVariableInteger().toLong())
                assertEquals(1, body.readUnsignedByte())
                assertEquals(0, body.available())
            }
        }
        val stored = runInterruptible(Dispatchers.IO) {
            storage.ownedSessionStorage.currentSubscriptions(clientId = clientId, onlineOnly = false)
        }
        assertEquals(filtersByIdentifier, stored.associate { it.subscriptionIdentifier to it.topicFilter })
    }

    @ParameterizedTest
    @CsvSource(
        "zero, 130", "duplicate, 130", "disallowed, 129", "unknown, 129",
        "non-shortest, 129", "truncated, 129", "invalid-utf8, 129", "null-character, 129"
    )
    fun `MQTT5 TCP SUBSCRIBE rejects invalid properties before saving subscriptions`(
        scenario: String,
        disconnectReason: Int
    ) = withBroker {
        val clientId = "subscribe-property-$scenario"
        val subscriber = connect(clientId, 5).first
        val sessionOwner = owner(clientId)
        val properties = when (scenario) {
            "zero" -> byteArrayOf(0x0B, 0)
            "duplicate" -> byteArrayOf(0x0B, 1, 0x0B, 2)
            "disallowed" -> byteArrayOf(0x23, 0, 1) // Topic Alias is legal on PUBLISH.
            "unknown" -> byteArrayOf(0x7F)
            "non-shortest" -> byteArrayOf(0x0B, 0x81.toByte(), 0) // Subscription Identifier 1 needs one byte.
            "truncated" -> byteArrayOf(0x26, 0, 2, 'x'.code.toByte()) // User Property name exceeds property section.
            "invalid-utf8" -> byteArrayOf(0x26, 0, 1, 0xFF.toByte(), 0, 0)
            "null-character" -> byteArrayOf(0x26, 0, 0, 0, 1, 0)
            else -> error("Unknown SUBSCRIBE scenario: $scenario")
        }
        runInterruptible(Dispatchers.IO) {
            subscriber.writePacket(0x82, mqtt5SubscribeBody(1, "properties/subscribe/rejected", properties))
            subscriber.readMqtt5Disconnect(disconnectReason)
        }
        awaitDisconnection(sessionOwner)
        val stored = runInterruptible(Dispatchers.IO) {
            storage.ownedSessionStorage.currentSubscriptions(clientId = clientId, onlineOnly = false)
        }
        assertTrue(stored.isEmpty(), "A rejected SUBSCRIBE must leave no persistent subscriptions")
    }

    @Test
    fun `MQTT5 TCP enforces the advertised inbound packet size including the fixed header`() =
        withBroker(maxMessageSize = 131) {
            val peer = connect("mqtt5-packet-size", 5, expectedMaximumPacketSize = 131).first
            val limitPacket = publishAtBoundary(protocol = 5, packetId = 54, length = 131)
            val oversizedPacket = publishAtBoundary(protocol = 5, packetId = 55, length = 132)
            runInterruptible(Dispatchers.IO) {
                peer.getOutputStream().apply {
                    write(limitPacket)
                    flush()
                }
                peer.readMqtt5Acknowledgement(0x40, 54)
                peer.getOutputStream().apply {
                    write(oversizedPacket + packet(0xC0, byteArrayOf()))
                    flush()
                }
                peer.readMqtt5Disconnect(0x95)
            }
        }

    @ParameterizedTest
    @ValueSource(strings = ["non-minimal", "unfinished-fourth-byte"])
    fun `MQTT5 TCP rejects malformed Remaining Length encodings`(scenario: String) = withBroker {
        val peer = connect("mqtt5-remaining-length-$scenario", 5).first
        val remainingLength = when (scenario) {
            "non-minimal" -> byteArrayOf(0x80.toByte(), 0)
            // A fifth byte is forbidden. The broker must reject as soon as it reads this fourth one.
            "unfinished-fourth-byte" -> ByteArray(4) { 0x80.toByte() }
            else -> error("Unknown Remaining Length encoding: $scenario")
        }
        runInterruptible(Dispatchers.IO) {
            peer.getOutputStream().apply {
                write(byteArrayOf(0xC0.toByte()) + remainingLength)
                flush()
            }
            peer.readMqtt5Disconnect(0x81)
        }
    }

    @Test
    fun `MQTT311 TCP enforces the inbound packet size including the fixed header`() =
        withBroker(maxMessageSize = 131) {
            val peer = connect("mqtt311-packet-size", 4).first
            val limitPacket = publishAtBoundary(protocol = 4, packetId = 54, length = 131)
            val oversizedPacket = publishAtBoundary(protocol = 4, packetId = 55, length = 132)
            runInterruptible(Dispatchers.IO) {
                peer.getOutputStream().apply {
                    write(limitPacket)
                    flush()
                }
                peer.readAcknowledgement(0x40, 54)
                peer.getOutputStream().apply {
                    write(oversizedPacket)
                    flush()
                }
                assertEquals(-1, peer.getInputStream().read(), "An oversized MQTT 3.1.1 PUBLISH must close the transport")
            }
        }

    @Test
    fun `MQTT5 TCP sends a complete CONNACK at the client Maximum Packet Size`() = withBroker(
        maxMessageSize = 1_024,
        maxTopicAlias = 2
    ) {
        val clientId = "a".repeat(32)
        runInterruptible(Dispatchers.IO) {
            val peer = Socket("127.0.0.1", port).apply { soTimeout = 5_000 }
            peers.add(peer)
            peer.getOutputStream().apply {
                write(mqtt5ConnectPacket(clientId, byteArrayOf(0x27, 0, 0, 0, 16)))
                flush()
            }
            val (header, body) = peer.readPacket()
            assertEquals(0x20, header)
            assertEquals(0, body[0].toInt(), "A fresh connection has no previous session")
            assertEquals(0, body[1].toInt(), "All configured limits fit in a successful CONNACK")
            assertConnackLimits(body, expectedTopicAliasMaximum = 2, expectedMaximumPacketSize = 1_024,
                expectedReceiveMaximum = 10)
            assertEquals(16, packet(header, body).size)
            peer.writePacket(0xC0, byteArrayOf())
            val (pingHeader, pingBody) = peer.readPacket()
            assertEquals(0xD0, pingHeader)
            assertTrue(pingBody.isEmpty())
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `MQTT5 TCP declines a Maximum Packet Size below CONNACK before beginning a session`(maximum: Int) = withBroker(
        spyOwnedStorage = true
    ) {
        val existingId = "connack-size-current-owner"
        val newId = "connack-size-no-owner"
        val current = connect(existingId, 5).first
        val currentOwner = owner(existingId)
        val properties = byteArrayOf(0x27, 0, 0, 0, maximum.toByte(), 0x11, 0, 0, 0, 60)
        val sessions = storage.ownedSessionStorage
        val preparationsBefore = Mockito.mockingDetails(sessions).invocations.count { it.method.name == "beginConnect" }

        runInterruptible(Dispatchers.IO) {
            for (clientId in listOf(existingId, newId)) {
                val peer = Socket("127.0.0.1", port).apply { soTimeout = 5_000 }
                peers.add(peer)
                peer.getOutputStream().apply {
                    write(mqtt5ConnectPacket(clientId, properties))
                    flush()
                }
                if (maximum == 5) {
                    val (header, body) = peer.readPacket()
                    assertEquals(0x20, header)
                    assertEquals(listOf(0, 0x83, 0), body.map { it.toInt() and 0xFF })
                    assertEquals(maximum, packet(header, body).size)
                }
                assertEquals(-1, peer.getInputStream().read(), "A peer unable to receive successful CONNACK must be closed")
            }

            assertNull(storage.ownedSessionStorage.getClient(newId))
            current.writePacket(0xC0, byteArrayOf())
            val (header, body) = current.readPacket()
            assertEquals(0xD0, header)
            assertTrue(body.isEmpty())
        }
        assertEquals(preparationsBefore, Mockito.mockingDetails(sessions).invocations.count {
            it.method.name == "beginConnect"
        })
        assertEquals(currentOwner, owner(existingId))
    }

    @Test
    fun `MQTT5 TCP CONNACK returns the Assigned Client Identifier for an empty CONNECT identifier`() =
        withBroker(maxMessageSize = 1_024, maxTopicAlias = 2) {
            runInterruptible(Dispatchers.IO) {
                val peer = Socket("127.0.0.1", port).apply { soTimeout = 5_000 }
                peers.add(peer)
                peer.getOutputStream().apply {
                    write(mqtt5ConnectPacket("", byteArrayOf(0x27, 0, 0, 0, 128.toByte()), cleanStart = true))
                    flush()
                }
                val (header, body) = peer.readPacket()
                assertEquals(0x20, header)
                assertEquals(0, body[0].toInt())
                assertEquals(0, body[1].toInt())
                assertConnackLimits(body, expectedTopicAliasMaximum = 2, expectedMaximumPacketSize = 1_024,
                    expectedReceiveMaximum = 10, expectAssignedClientIdentifier = true)
                assertTrue(packet(header, body).size <= 128)
            }
        }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `configured client identifier maximum rejects longer identifiers and accepts the boundary`(protocol: Int) =
        withBroker(maxClientIdLength = 4) {
            val accepted = connect("1234", protocol, clean = true)
            assertEquals(false, accepted.second)
            runInterruptible(Dispatchers.IO) {
                val peer = Socket("127.0.0.1", port).apply { soTimeout = 5_000 }
                peers.add(peer)
                peer.getOutputStream().apply {
                    if (protocol == 5) {
                        write(mqtt5ConnectPacket("12345", byteArrayOf(), cleanStart = true))
                    } else {
                        write(packet(0x10, encode {
                            writeUTF("MQTT"); writeByte(4); writeByte(2); writeShort(30); writeUTF("12345")
                        }))
                    }
                    flush()
                }
                val (header, body) = peer.readPacket()
                assertEquals(0x20, header)
                assertEquals(if (protocol == 5) 0x85 else 2, body[1].toInt() and 0xFF)
                assertEquals(-1, peer.getInputStream().read(), "Rejected client must be closed")
            }
        }

    @Test
    fun `MQTT5 TCP omits the SUBACK Reason String to meet the client Maximum Packet Size`() = withBroker {
        val subscriberId = "minimum-suback"
        val subscriber = connect(subscriberId, 5, maximumPacketSize = 16).first
        val legalFilter = "packet-size/suback"
        val packetId = 54
        runInterruptible(Dispatchers.IO) {
            subscriber.writePacket(0x82, encode {
                writeShort(packetId)
                writeByte(0)
                writeUTF(legalFilter)
                writeByte(1)
                writeUTF("packet-size/+invalid")
                writeByte(1)
            })
            val (header, body) = subscriber.readPacket()
            assertEquals(0x90, header)
            assertEquals(listOf(0, packetId, 0, 1, 0x8F), body.map { it.toInt() and 0xFF },
                "The shortened SUBACK retains the Packet Identifier and both original reason codes in order")
            assertEquals(7, packet(header, body).size)
        }
        val stored = runInterruptible(Dispatchers.IO) {
            storage.ownedSessionStorage.currentSubscriptions(clientId = subscriberId)
        }
        assertEquals(listOf(legalFilter), stored.map { it.topicFilter })
    }

    @Test
    fun `MQTT5 TCP closes rather than accepting subscriptions whose minimal SUBACK exceeds Maximum Packet Size`() =
        withBroker {
            val subscriberId = "oversized-minimum-suback"
            val subscriber = connect(subscriberId, 5, maximumPacketSize = 16).first
            val sessionOwner = owner(subscriberId)
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0x82, encode {
                    writeShort(54)
                    writeByte(0)
                    // A SUBACK with twelve reason codes and no properties still needs seventeen bytes.
                    repeat(12) { index ->
                        writeUTF("packet-size/suback/$index")
                        writeByte(1)
                    }
                })
                assertEquals(-1, subscriber.getInputStream().read())
            }
            awaitDisconnection(sessionOwner)
            val stored = runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.currentSubscriptions(clientId = subscriberId, onlineOnly = false)
            }
            assertTrue(stored.isEmpty(), "The unacknowledgeable SUBSCRIBE must leave no persistent subscriptions")
        }

    @Test
    fun `MQTT5 TCP omits the DISCONNECT Reason String to meet the client Maximum Packet Size`() =
        withBroker(rateLimit = RateLimitConfig(enabled = true, maxMessagesPerSecond = 1, rejectThreshold = 1)) {
            val publisher = connect("packet-size-rate-limit", 5, maximumPacketSize = 16).first
            runInterruptible(Dispatchers.IO) {
                val publish = packet(0x30, encode {
                    writeUTF("packet-size/ratelimit")
                    writeByte(0)
                    writeByte('x'.code)
                })
                publisher.getOutputStream().apply {
                    write(publish + publish + publish)
                    flush()
                }
                val (header, body) = publisher.readPacket()
                assertEquals(0xE0, header)
                assertEquals(0x96, body.first().toInt() and 0xFF, "The Message Rate Too High reason is retained")
                assertTrue(body.contentEquals(byteArrayOf(0x96.toByte())) ||
                    body.contentEquals(byteArrayOf(0x96.toByte(), 0)),
                    "The client receives a DISCONNECT without an optional Reason String")
                assertEquals(-1, publisher.getInputStream().read())
            }
        }

    @Test
    fun `MQTT5 TCP respects the subscriber Maximum Packet Size for QoS1 PUBLISH`() = withBroker {
        val maximumPacketSize = 131
        val topic = "packet-size/outbound"
        val subscriber = connect("packet-size-subscriber", 5, maximumPacketSize = maximumPacketSize).first
        subscribe(subscriber, topic, 5)
        val publisher = connect("packet-size-publisher", 5).first
        // The subscriber's Subscription Identifier adds two property bytes to every delivery.
        val variableHeader = mqtt5Qos1Or2PublishBody(1, topic, byteArrayOf(0x0B, 17), "")
        val boundaryPayload = "x".repeat(maximumPacketSize - 3 - variableHeader.size)

        runInterruptible(Dispatchers.IO) {
            fun publish(packetId: Int, payload: String) {
                publisher.writePacket(0x32, mqtt5Qos1Or2PublishBody(packetId, topic, byteArrayOf(), payload))
                publisher.readMqtt5Acknowledgement(0x40, packetId)
            }

            fun receive(expectedPayload: String, expectedPacketSize: Int? = null) {
                val delivery = subscriber.readPacket()
                expectedPacketSize?.let { assertEquals(it, packet(delivery.first, delivery.second).size) }
                val packetId = readMqtt5Publication(delivery, topic, expectedPayload, 0x32)
                subscriber.writePacket(0x40, encode { writeShort(packetId) })
            }

            publish(54, boundaryPayload)
            receive(boundaryPayload, expectedPacketSize = maximumPacketSize)
            publish(55, boundaryPayload + "x")
            publish(56, "next")
            receive("next")
        }
    }

    @Test
    fun `MQTT5 TCP counts UTF-8 and properties toward the QoS0 Maximum Packet Size`() = withBroker {
        val maximumPacketSize = 131
        val topic = "packet-size/设备"
        val subscriber = connect("qos0-packet-size-subscriber", 5, maximumPacketSize = maximumPacketSize).first
        subscribe(subscriber, topic, 5, qos = 0)
        val publisher = connect("qos0-packet-size-publisher", 5).first
        val properties = encode {
            writeByte(0x02)
            writeInt(60)
            writeByte(0x26)
            writeUTF("来源")
            writeUTF("现场")
        }
        val deliveredPropertiesLength = properties.size + 2 // Subscription Identifier 17.
        val deliveredVariableHeader = encode {
            writeUTF(topic)
            writeVariableInteger(deliveredPropertiesLength)
        }
        // A 128-byte Remaining Length uses two bytes. QoS 0 has no Packet Identifier.
        val boundaryPayload = "x".repeat(maximumPacketSize - 3 - deliveredVariableHeader.size - deliveredPropertiesLength)

        runInterruptible(Dispatchers.IO) {
            fun publish(payload: String) {
                publisher.writePacket(0x30, encode {
                    writeUTF(topic)
                    writeVariableInteger(properties.size)
                    write(properties)
                    write(payload.toByteArray(Charsets.UTF_8))
                })
            }

            fun receive(expectedPayload: String, expectedPacketSize: Int? = null) {
                val delivery = subscriber.readPacket()
                assertEquals(0x30, delivery.first)
                expectedPacketSize?.let { assertEquals(it, packet(delivery.first, delivery.second).size) }
                val body = DataInputStream(delivery.second.inputStream())
                assertEquals(topic, body.readUTF())
                val propertyLength = body.readVariableInteger()
                assertEquals(deliveredPropertiesLength, propertyLength)
                body.skipNBytes(propertyLength.toLong())
                assertEquals(expectedPayload, body.readAllBytes().decodeToString())
            }

            publish(boundaryPayload)
            receive(boundaryPayload, expectedPacketSize = maximumPacketSize)
            publish(boundaryPayload + "x")
            publish("next")
            receive("next")
        }
    }

    @Test
    fun `MQTT5 TCP skips oversized durable QoS2 PUBLISH without leaving outbound inflight`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "packet-size/durable"
            val subscriberId = "durable-packet-size-subscriber"
            val subscriber = connect(subscriberId, 5, maximumPacketSize = 131).first
            subscribe(subscriber, topic, 5, qos = 2)
            val subscriberOwner = owner(subscriberId)
            val publisher = connect("durable-packet-size-publisher", 5).first
            val sessions = storage.ownedSessionStorage
            val oversizedPayload = "x".repeat(200)
            val oversizedCompleted = CompletableDeferred<Unit>()
            doAnswer { invocation ->
                val publication = invocation.getArgument<DurablePublication>(0)
                val completed = invocation.callRealMethod() as Boolean
                if (completed && publication.publication.payload.decodeToString() == oversizedPayload) {
                    oversizedCompleted.complete(Unit)
                }
                completed
            }.whenever(sessions).completePublication(any(), any())

            fun publish(packetId: Int, payload: String) {
                publisher.writePacket(0x34, mqtt5Qos1Or2PublishBody(packetId, topic, byteArrayOf(), payload))
                publisher.readMqtt5Acknowledgement(0x50, packetId)
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readMqtt5Acknowledgement(0x70, packetId)
            }

            runInterruptible(Dispatchers.IO) { publish(54, oversizedPayload) }
            withTimeout(5_000) { oversizedCompleted.await() }
            assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound.isEmpty() },
                "Skipping a durable delivery must not leave a pending outbound exchange")

            runInterruptible(Dispatchers.IO) {
                publish(55, "next")
                val packetId = readMqtt5Publication(subscriber.readPacket(), topic, "next", 0x34)
                subscriber.writePacket(0x50, encode { writeShort(packetId) })
                subscriber.readMqtt5Acknowledgement(0x62, packetId)
                subscriber.writePacket(0x70, encode { writeShort(packetId) })
            }
            subscribe(subscriber, "$topic/barrier", 5)
            assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound.isEmpty() })
        }

    @Test
    fun `MQTT5 TCP reconnect at a lower Maximum Packet Size skips only oversized PUBLISH replay`() = withBroker {
        val topic = "packet-size/replay"
        val subscriberId = "replay-packet-size-subscriber"
        val subscriber = connect(subscriberId, 5, maximumPacketSize = 512).first
        subscribe(subscriber, topic, 5)
        val previousOwner = owner(subscriberId)
        val publisher = connect("replay-packet-size-publisher", 5).first
        val sessions = storage.ownedSessionStorage
        val largePayload = "x".repeat(200)
        val smallPayload = "next"

        val (largeId, smallId) = runInterruptible(Dispatchers.IO) {
            fun publish(packetId: Int, payload: String): Int {
                publisher.writePacket(0x32, mqtt5Qos1Or2PublishBody(packetId, topic, byteArrayOf(), payload))
                publisher.readMqtt5Acknowledgement(0x40, packetId)
                return readMqtt5Publication(subscriber.readPacket(), topic, payload, 0x32)
            }
            publish(54, largePayload) to publish(55, smallPayload)
        }
        assertEquals(listOf(largeId, smallId),
            runInterruptible(Dispatchers.IO) { sessions.snapshot(previousOwner).outbound.map { it.messageId } })
        disconnect(subscriber, previousOwner)

        val (replacement, sessionPresent) = connect(subscriberId, 5, maximumPacketSize = 131)
        assertTrue(sessionPresent)
        val currentOwner = owner(subscriberId)
        assertEquals(previousOwner.sessionId, currentOwner.sessionId)
        runInterruptible(Dispatchers.IO) {
            val replayedId = readMqtt5Publication(replacement.readPacket(), topic, smallPayload, 0x3A)
            assertEquals(smallId, replayedId, "The legal replay retains its original packet identifier")
        }
        assertEquals(listOf(smallId),
            runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.map { it.messageId } })
        runInterruptible(Dispatchers.IO) {
            replacement.writePacket(0x40, encode { writeShort(smallId) })
        }
        subscribe(replacement, "$topic/barrier", 5)
        assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() })
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `normal MQTT disconnect cancels live and retained Will delivery`(protocol: Int) = withBroker {
        val topic = "will/normal/status"
        val subscriber = connect("will-normal-live", protocol, clean = true).first
        subscribe(subscriber, topic, protocol)
        val publisherId = "will-normal-publisher"
        val publisher = connect(
            publisherId, protocol, clean = true, willTopic = topic, willPayload = "offline", willRetain = true
        ).first
        val publisherOwner = owner(publisherId)
        val sessions = storage.ownedSessionStorage
        val willId = runInterruptible(Dispatchers.IO) { requireNotNull(sessions.snapshot(publisherOwner).willId) }

        disconnect(publisher, publisherOwner)

        // A finished close must remove the durable Will before checking asynchronous delivery.
        assertNull(runInterruptible(Dispatchers.IO) { sessions.getWill(publisherOwner, willId) })
        runInterruptible(Dispatchers.IO) {
            subscriber.writePacket(0xC0, byteArrayOf())
            val (header, body) = subscriber.readPacket()
            assertEquals(0xD0, header, "A live subscriber must receive PINGRESP without a Will")
            assertEquals(0, body.size)
        }

        val laterSubscriber = connect("will-normal-later", protocol, clean = true).first
        subscribe(laterSubscriber, topic, protocol)
        // A second SUBACK follows the first subscription's retained replay on this socket.
        subscribe(laterSubscriber, "$topic/fence", protocol)
    }

    @Test
    fun `MQTT5 TCP Disconnect with Will Message delivers the Will`() = withBroker {
        val topic = "will/disconnect/status"
        val payload = "offline"
        val subscriber = connect("will-disconnect-subscriber", 5, clean = true).first
        subscribe(subscriber, topic, 5)
        val publisherId = "will-disconnect-publisher"
        val publisher = connect(publisherId, 5, willTopic = topic, willPayload = payload).first

        // Reason 0x04 requests Will publication and the property length is zero.
        disconnect(publisher, owner(publisherId), byteArrayOf(0x04, 0x00))

        runInterruptible(Dispatchers.IO) {
            val packetId = readMqtt5Publication(subscriber.readPacket(), topic, payload, 0x32)
            assertTrue(packetId > 0, "A QoS 1 Will must have a valid packet identifier")
            subscriber.writePacket(0x40, encode { writeShort(packetId) })
        }
    }

    @Test
    fun `abnormal close delivers a retained durable Will to live and later TCP subscribers`() = withBroker {
        val topic = "will/retained/status"
        val subscriber = connect("will-live-subscriber", 4).first
        subscribe(subscriber, topic, 4)
        val publisher = connect("will-publisher", 4, willTopic = topic, willPayload = "offline", willRetain = true).first
        val publisherOwner = owner("will-publisher")
        runInterruptible(Dispatchers.IO) { publisher.close() }
        awaitDisconnection(publisherOwner)
        runInterruptible(Dispatchers.IO) {
            val delivery = subscriber.readPacket()
            assertEquals(0x32, delivery.first, "MQTT 3.1.1 live delivery must clear RETAIN")
            val body = DataInputStream(delivery.second.inputStream())
            assertEquals(topic, body.readUTF())
            val id = body.readUnsignedShort()
            assertEquals("offline", String(body.readAllBytes(), Charsets.UTF_8))
            subscriber.writePacket(0x40, encode { writeShort(id) })
        }
        val later = connect("will-later-subscriber", 4).first
        subscribe(later, topic, 4)
        runInterruptible(Dispatchers.IO) {
            val retained = later.readPacket()
            assertEquals(0x33, retained.first, "A later subscriber must receive the retained Will")
            val body = DataInputStream(retained.second.inputStream())
            assertEquals(topic, body.readUTF())
            val id = body.readUnsignedShort()
            assertEquals("offline", String(body.readAllBytes(), Charsets.UTF_8))
            later.writePacket(0x40, encode { writeShort(id) })
        }
    }

    @Test
    // 会话立即到期时按 MQTT 5 属性发送遗嘱。
    fun `MQTT5 TCP publishes a Will with its properties when the session ends`() = withBroker {
        val topic = "will/mqtt5/status"
        val payload = """{"status":"offline"}"""
        val contentType = "application/json"
        val userProperties = listOf("source" to "device", "source" to "gateway")
        val subscriber = connect("mqtt5-will-subscriber", 5).first
        subscribe(subscriber, topic, 5)
        val publisher = connect(
            "mqtt5-will-publisher", 5, clean = true, willTopic = topic, willPayload = payload,
            willProperties = encode {
                writeByte(0x18)
                writeInt(30)
                writeByte(0x03)
                writeUTF(contentType)
                userProperties.forEach { (key, value) ->
                    writeByte(0x26)
                    writeUTF(key)
                    writeUTF(value)
                }
            }
        ).first

        runInterruptible(Dispatchers.IO) {
            publisher.close()
            // Session Expiry is zero, so the Will is due before the 30-second delay.
            val (header, data) = subscriber.readPacket()
            assertEquals(0x32, header)
            val body = DataInputStream(data.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            val propertyBytes = ByteArray(body.readVariableInteger()).also(body::readFully)
            val properties = DataInputStream(propertyBytes.inputStream())
            var deliveredContentType: String? = null
            var subscriptionId: Int? = null
            val deliveredUserProperties = mutableListOf<Pair<String, String>>()
            while (properties.available() > 0) {
                when (val identifier = properties.readVariableInteger()) {
                    0x03 -> deliveredContentType = properties.readUTF()
                    0x0B -> subscriptionId = properties.readVariableInteger()
                    0x26 -> deliveredUserProperties += properties.readUTF() to properties.readUTF()
                    else -> error("Unexpected downstream Will PUBLISH property $identifier")
                }
            }
            assertEquals(contentType, deliveredContentType)
            assertEquals(17, subscriptionId)
            assertEquals(userProperties, deliveredUserProperties)
            assertEquals(payload, body.readAllBytes().decodeToString())
            subscriber.writePacket(0x40, encode { writeShort(packetId) })
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `persistent reconnect receives QoS 1 published while disconnected`(protocol: Int) = withBroker {
        val clientId = "offline-qos1-subscriber"
        val topic = "reconnect/offline/value"
        val payload = "published-while-disconnected"
        val subscriber = connect(clientId, protocol).first
        subscribe(subscriber, "reconnect/offline/#", protocol, qos = 0)
        subscribe(subscriber, topic, protocol)
        disconnect(subscriber, owner(clientId))

        val publisher = connect("offline-qos1-publisher", protocol, clean = true).first
        runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x32, encode {
                writeUTF(topic)
                writeShort(19)
                if (protocol == 5) writeByte(0)
                write(payload.toByteArray(Charsets.UTF_8))
            })
            if (protocol == 5) publisher.readMqtt5Acknowledgement(0x40, 19)
            else publisher.readAcknowledgement(0x40, 19)
        }

        val (replacement, sessionPresent) = connect(clientId, protocol)
        assertTrue(sessionPresent, "CONNACK must restore the existing persistent session")
        runInterruptible(Dispatchers.IO) {
            val delivery = replacement.readPacket()
            val packetId = if (protocol == 5) readMqtt5Publication(delivery, topic, payload, 0x32)
            else readPublication(delivery, topic, payload, 0x32)
            assertTrue(packetId > 0, "A QoS 1 delivery must have a packet identifier")
            replacement.writePacket(0x40, encode { writeShort(packetId) })
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `sharding offline persistent QoS 2 replays FIFO through the full handshake`(protocol: Int) =
        withBroker(sharding = true, spyOwnedStorage = true) {
            val clientId = "sharding-offline-qos2-subscriber"
            val topic = "sharding/offline/qos2"
            val sessions = storage.ownedSessionStorage
            val accepted = CountDownLatch(2)
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as PublicationDeliveryResult
                val target = invocation.getArgument<PublicationDeliveryTarget>(1)
                if (target.clientId == clientId && invocation.getArgument<SessionOwner?>(2) == null &&
                    result == PublicationDeliveryResult.ACCEPTED) accepted.countDown()
                result
            }.whenever(sessions).acceptPublicationDelivery(any(), any(), anyOrNull(), anyOrNull())
            val subscriber = connect(clientId, protocol, sessionExpirySeconds = 60).first
            subscribe(subscriber, topic, protocol, qos = 2)
            val previousOwner = owner(clientId)
            disconnect(subscriber, previousOwner)
            val publisher = connect("sharding-offline-qos2-publisher", protocol, clean = true).first

            runInterruptible(Dispatchers.IO) {
                for ((packetId, payload) in listOf(11 to "first-offline-qos2", 12 to "second-offline-qos2")) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic)
                        writeShort(packetId)
                        if (protocol == 5) writeByte(0)
                        write(payload.toByteArray(Charsets.UTF_8))
                    })
                    if (protocol == 5) publisher.readMqtt5Acknowledgement(0x50, packetId)
                    else publisher.readAcknowledgement(0x50, packetId)
                    publisher.writePacket(0x62, encode { writeShort(packetId) })
                    if (protocol == 5) publisher.readMqtt5Acknowledgement(0x70, packetId)
                    else publisher.readAcknowledgement(0x70, packetId)
                }
            }
            assertTrue(runInterruptible(Dispatchers.IO) { accepted.await(10, TimeUnit.SECONDS) },
                "Both offline QoS 2 targets must be accepted into the durable ledger")

            val (replacement, sessionPresent) = connect(clientId, protocol, sessionExpirySeconds = 60)
            assertTrue(sessionPresent, "CONNACK must restore the offline persistent session")
            runInterruptible(Dispatchers.IO) {
                val payloads = listOf("first-offline-qos2", "second-offline-qos2")
                val packetIds = mutableListOf<Int>()
                val released = mutableSetOf<Int>()
                while (packetIds.size < payloads.size || released.size < payloads.size) {
                    val packet = replacement.readPacket()
                    when (packet.first) {
                        0x3C -> {
                            assertTrue(packetIds.size < payloads.size)
                            val packetId = if (protocol == 5) {
                                readMqtt5Publication(packet, topic, payloads[packetIds.size], 0x3C)
                            } else {
                                readPublication(packet, topic, payloads[packetIds.size], 0x3C)
                            }
                            assertTrue(packetId in 1..65535)
                            packetIds += packetId
                            replacement.writePacket(0x50, encode { writeShort(packetId) })
                        }
                        0x62 -> {
                            val packetId = DataInputStream(packet.second.inputStream()).readUnsignedShort()
                            assertTrue(released.add(packetId), "Each PUBREC must produce exactly one PUBREL")
                            replacement.writePacket(0x70, encode { writeShort(packetId) })
                        }
                        else -> error("Unexpected replay packet: ${packet.first}")
                    }
                }
                assertEquals(2, packetIds.toSet().size, "Each offline delivery needs its own packet identifier")
                assertEquals(packetIds.toSet(), released, "Every accepted QoS 2 delivery must complete PUBREL/PUBCOMP")
                replacement.writePacket(0xC0, byteArrayOf())
                assertEquals(0xD0, replacement.readPacket().first)
            }
            val currentOwner = owner(clientId)
            withTimeout(5_000) {
                while (runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isNotEmpty() }) delay(10)
            }
        }

    @Test
    fun `QoS 1 during persistent reactivation waits for the current connection`() =
        withBroker(spyOwnedStorage = true) {
            val clientId = "offline-qos1-reconnecting-subscriber"
            val topic = "reconnect/offline/race"
            val payload = "published-during-activation"
            val subscriber = connect(clientId, 4).first
            subscribe(subscriber, topic, 4)
            disconnect(subscriber, owner(clientId))
            val publisher = connect("offline-qos1-concurrent-publisher", 4, clean = true).first
            val sessions = storage.ownedSessionStorage
            val activated = CountDownLatch(1)
            val allowConnack = CountDownLatch(1)
            val targetChecked = CountDownLatch(1)
            doAnswer { invocation ->
                val claim = invocation.getArgument<SessionConnectClaim>(0)
                val result = invocation.callRealMethod()
                if (claim.request.clientId == clientId) {
                    activated.countDown()
                    check(allowConnack.await(8, TimeUnit.SECONDS)) { "Reconnect should be released by the test" }
                }
                result
            }.whenever(sessions).activate(any())
            doAnswer { invocation ->
                invocation.callRealMethod().also { targetChecked.countDown() }
            }.whenever(sessions).enqueueOfflineQos1(any(), any(), any(), any(), anyOrNull())

            coroutineScope {
                val reconnect = async { connect(clientId, 4) }
                try {
                    runInterruptible(Dispatchers.IO) {
                        assertTrue(activated.await(5, TimeUnit.SECONDS), "The same session must activate before the publication")
                        publisher.writePacket(0x32, encode {
                            writeUTF(topic)
                            writeShort(22)
                            write(payload.toByteArray(Charsets.UTF_8))
                        })
                        assertTrue(targetChecked.await(5, TimeUnit.SECONDS), "The publisher must observe the activated session")
                        publisher.soTimeout = 200
                        assertThrows(SocketTimeoutException::class.java, { publisher.readPacket() },
                            "The publisher must remain connected while the subscriber's CONNECT completes")
                        publisher.soTimeout = 5_000
                    }
                } finally {
                    allowConnack.countDown()
                }

                val (replacement, sessionPresent) = reconnect.await()
                assertTrue(sessionPresent)
                runInterruptible(Dispatchers.IO) {
                    publisher.readAcknowledgement(0x40, 22)
                    val packetId = readPublication(replacement.readPacket(), topic, payload, 0x32)
                    replacement.writePacket(0x40, encode { writeShort(packetId) })
                }
            }
        }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `clean reconnect discards the old subscription and queued QoS 1 delivery`(protocol: Int) = withBroker {
        val clientId = "clean-reconnect-subscriber"
        val oldTopic = "clean-reconnect/old"
        val newTopic = "clean-reconnect/new"
        val subscriber = connect(clientId, protocol).first
        subscribe(subscriber, oldTopic, protocol)
        disconnect(subscriber, owner(clientId))

        val publisher = connect("clean-reconnect-publisher", protocol, clean = true).first
        suspend fun publish(packetId: Int, topic: String, payload: String) = runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x32, encode {
                writeUTF(topic)
                writeShort(packetId)
                if (protocol == 5) writeByte(0)
                write(payload.encodeToByteArray())
            })
            if (protocol == 5) publisher.readMqtt5Acknowledgement(0x40, packetId)
            else publisher.readAcknowledgement(0x40, packetId)
        }

        publish(19, oldTopic, "queued-before-clean-reconnect")
        val (replacement, sessionPresent) = connect(clientId, protocol, clean = true)
        assertFalse(sessionPresent, "Clean reconnect must start a new session")
        subscribe(replacement, newTopic, protocol)

        // The publisher's PUBACK follows local delivery. The first received PUBLISH must be the new topic.
        publish(20, oldTopic, "sent-after-clean-reconnect")
        val marker = "new-subscription-delivery"
        publish(21, newTopic, marker)
        runInterruptible(Dispatchers.IO) {
            val packet = replacement.readPacket()
            val packetId = if (protocol == 5) readMqtt5Publication(packet, newTopic, marker, 0x32)
            else readPublication(packet, newTopic, marker, 0x32)
            assertTrue(packetId > 0, "A QoS 1 delivery must have a packet identifier")
            replacement.writePacket(0x40, encode { writeShort(packetId) })
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `persistent reconnect receives local publications without subscribing again`(protocol: Int) = withBroker {
        val topic = "reconnect/local/value"
        val first = connect("persistent-subscriber", protocol)
        assertFalse(first.second)
        subscribe(first.first, topic, protocol)
        val previousOwner = owner("persistent-subscriber")
        disconnect(first.first, previousOwner)

        val replacement = connect("persistent-subscriber", protocol)
        assertTrue(replacement.second, "CONNACK must restore the existing persistent session")
        val currentOwner = owner("persistent-subscriber")
        assertEquals(previousOwner.sessionId, currentOwner.sessionId)
        assertNotEquals(previousOwner.connectionId, currentOwner.connectionId)
        assertTrue(currentOwner.epoch > previousOwner.epoch)
        val publisher = connect("local-publisher", protocol, clean = true).first
        runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x32, encode {
                writeUTF(topic)
                writeShort(19)
                if (protocol == 5) writeByte(0)
                write("restored-local-delivery".toByteArray(Charsets.UTF_8))
            })
            val acknowledgement = publisher.readPacket()
            assertEquals(0x40, acknowledgement.first)
            assertEquals(19, DataInputStream(acknowledgement.second.inputStream()).readUnsignedShort())

            // No SUBSCRIBE is sent on this connection. The production CONNECT path
            // must publish its restored owner and filters to the local routing tree.
            val delivery = replacement.first.readPacket()
            assertEquals(0x32, delivery.first)
            val body = DataInputStream(delivery.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            if (protocol == 5) {
                assertEquals(2, body.readUnsignedByte())
                assertEquals(0x0B, body.readUnsignedByte())
                assertEquals(17, body.readUnsignedByte(), "The restored subscription identifier must be retained")
            }
            assertEquals("restored-local-delivery", String(body.readAllBytes(), Charsets.UTF_8))
            replacement.first.writePacket(0x40, byteArrayOf((packetId ushr 8).toByte(), packetId.toByte()))
        }
    }

    @Test
    fun `MQTT5 TCP reconnect after finite session expiry starts a new session`() = withBroker {
        val clientId = "finite-expiry-subscriber"
        val expirySeconds = 1
        val subscriber = connect(clientId, 5, clean = false, sessionExpirySeconds = expirySeconds).first
        subscribe(subscriber, "reconnect/finite-expiry", 5)
        disconnect(subscriber, owner(clientId))

        // The close is already persisted, so the full interval elapses after the expiry timer starts.
        delay(expirySeconds * 1_000L)

        val (_, sessionPresent) = connect(clientId, 5, clean = false)
        assertFalse(sessionPresent, "CONNACK must report a new session after the previous one expires")
    }

    @ParameterizedTest(name = "override expiry at disconnect = {0}")
    @ValueSource(booleans = [false, true])
    fun `MQTT5 TCP DISCONNECT can end a persistent session immediately`(overrideExpiry: Boolean) = withBroker {
        val clientId = "disconnect-expiry-subscriber"
        val subscriber = connect(clientId, 5, clean = false, sessionExpirySeconds = 60).first
        subscribe(subscriber, "reconnect/disconnect-expiry", 5)
        val disconnectBody = if (overrideExpiry) {
            encode {
                writeByte(0) // Normal disconnection.
                writeByte(5) // Session Expiry Interval property length including its identifier.
                writeByte(0x11)
                writeInt(0)
            }
        } else byteArrayOf()
        disconnect(subscriber, owner(clientId), disconnectBody)

        val (_, sessionPresent) = connect(clientId, 5, clean = false)
        assertEquals(!overrideExpiry, sessionPresent, "A zero expiry override must end the session at disconnect")
    }

    @Test
    // 分片模式下，重连必须用恢复后的所有者重新登记持久订阅。
    fun `sharding persistent reconnect restores the current owner in the local subscription tree`() =
        withBroker(sharding = true) {
            val clientId = "sharding-persistent-subscriber"
            val filter = "sharding/reconnect/#"
            val topic = "sharding/reconnect/value"
            val first = connect(clientId, 4).first
            subscribe(first, filter, 4)
            val previousOwner = owner(clientId)
            disconnect(first, previousOwner)
            assertTrue(tree.findMatches(topic).isEmpty(), "Disconnect must retire the previous route")

            val replacement = connect(clientId, 4)

            assertTrue(replacement.second, "CONNACK must restore the persistent session")
            val currentOwner = owner(clientId)
            assertEquals(previousOwner.sessionId, currentOwner.sessionId)
            assertTrue(currentOwner.epoch > previousOwner.epoch)
            assertEquals(mapOf(clientId to listOf(filter)), tree.findMatches(topic))
            assertTrue(tree.matchesOwner(currentOwner, listOf(filter)))
            assertFalse(tree.matchesOwner(previousOwner, listOf(filter)))
        }

    @ParameterizedTest
    @ValueSource(booleans = [true, false])
    fun `sharded SUBACK waits for the subscription route`(routeInstalled: Boolean) =
        withBroker(sharding = true, spyOwnedStorage = true) {
            val topic = "sharding/suback/value"
            val subscriber = connect("sharding-suback-subscriber", 4).first
            val subscriberOwner = owner("sharding-suback-subscriber")
            val sessions = storage.ownedSessionStorage
            val routeEntered = CountDownLatch(1)
            val allowRoute = CountDownLatch(1)
            doAnswer { invocation ->
                routeEntered.countDown()
                check(allowRoute.await(5, TimeUnit.SECONDS)) { "Timed out waiting to install the subscription route" }
                if (routeInstalled) invocation.callRealMethod() else null
            }.whenever(sessions).currentSubscription(eq(subscriberOwner), eq(topic))

            try {
                runInterruptible(Dispatchers.IO) {
                    subscriber.writePacket(0x82, encode {
                        writeShort(9)
                        writeUTF(topic)
                        writeByte(1)
                    })
                    assertTrue(routeEntered.await(5, TimeUnit.SECONDS), "The configured shard owner must receive the subscription")
                    subscriber.soTimeout = 250
                    assertThrows(SocketTimeoutException::class.java, { subscriber.getInputStream().read() },
                        "Successful SUBACK must wait for the shard owner's subscription route")
                    subscriber.soTimeout = 5_000
                    allowRoute.countDown()
                    if (routeInstalled) {
                        subscriber.readSubAck(9)
                    } else {
                        assertEquals(-1, subscriber.getInputStream().read(),
                            "A rejected route must close the connection without a successful SUBACK")
                    }
                }
            } finally {
                allowRoute.countDown()
            }
        }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `overlapping subscriptions use the highest matching QoS`(protocol: Int) = withBroker {
        val topic = "overlap/device"
        val subscriber = connect("overlap-subscriber", protocol).first
        subscribe(subscriber, "overlap/#", protocol, qos = 0)
        subscribe(subscriber, topic, protocol, qos = 1)
        val publisher = connect("overlap-publisher", 4).first
        val payload = "highest-matching-qos"

        runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x32, encode {
                writeUTF(topic)
                writeShort(9)
                write(payload.toByteArray(Charsets.UTF_8))
            })
            publisher.readAcknowledgement(0x40, 9)
            val delivery = subscriber.readPacket()
            val packetId = if (protocol == 5) readMqtt5Publication(delivery, topic, payload, 0x32)
                else readPublication(delivery, topic, payload, 0x32)
            subscriber.writePacket(0x40, encode { writeShort(packetId) })
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `unsubscribe stops live delivery for the removed filter and preserves the other subscription`(protocol: Int) =
        withBroker {
            val removedFilter = "unsubscribe/removed/+"
            val removedTopic = "unsubscribe/removed/device"
            val keptTopic = "unsubscribe/kept"
            val subscriber = connect("unsubscribe-subscriber", protocol).first
            val publisher = connect("unsubscribe-publisher", protocol, clean = true).first
            subscribe(subscriber, removedFilter, protocol)
            subscribe(subscriber, keptTopic, protocol)

            runInterruptible(Dispatchers.IO) {
                fun publish(packetId: Int, topic: String, payload: String) {
                    publisher.writePacket(0x32, encode {
                        writeUTF(topic)
                        writeShort(packetId)
                        if (protocol == 5) writeByte(0)
                        write(payload.encodeToByteArray())
                    })
                    if (protocol == 5) publisher.readMqtt5Acknowledgement(0x40, packetId)
                    else publisher.readAcknowledgement(0x40, packetId)
                }

                fun receive(topic: String, payload: String) {
                    val packet = subscriber.readPacket()
                    val packetId = if (protocol == 5) readMqtt5Publication(packet, topic, payload, 0x32)
                    else readPublication(packet, topic, payload, 0x32)
                    subscriber.writePacket(0x40, encode { writeShort(packetId) })
                }

                publish(19, removedTopic, "before-unsubscribe")
                receive(removedTopic, "before-unsubscribe")

                val unsubscribeId = 8
                subscriber.writePacket(0xA2, encode {
                    writeShort(unsubscribeId)
                    if (protocol == 5) writeByte(0)
                    writeUTF(removedFilter)
                })
                if (protocol == 5) {
                    val (header, bytes) = subscriber.readPacket()
                    assertEquals(0xB0, header)
                    val body = DataInputStream(bytes.inputStream())
                    assertEquals(unsubscribeId, body.readUnsignedShort())
                    body.skipNBytes(body.readVariableInteger().toLong())
                    assertEquals(0, body.readUnsignedByte(), "UNSUBACK must report success for the removed filter")
                    assertEquals(0, body.available())
                } else {
                    subscriber.readAcknowledgement(0xB0, unsubscribeId)
                }

                // PUBACK follows local routing, so the next PUBLISH must be for the kept subscription.
                publish(20, removedTopic, "after-unsubscribe")
                publish(21, keptTopic, "kept-subscription")
                receive(keptTopic, "kept-subscription")
            }
        }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `clean MQTT sessions deliver QoS 0 1 and 2 over TCP`(protocol: Int) = withBroker {
        val topic = "clean-session/delivery"
        val (subscriber, subscriberSessionPresent) = connect("clean-subscriber", protocol, clean = true)
        val (publisher, publisherSessionPresent) = connect("clean-publisher", protocol, clean = true)
        assertFalse(subscriberSessionPresent)
        assertFalse(publisherSessionPresent)
        subscribe(subscriber, topic, protocol, qos = 2)

        fun Socket.expectAcknowledgement(header: Int, packetId: Int) {
            if (protocol == 5) readMqtt5Acknowledgement(header, packetId)
            else readAcknowledgement(header, packetId)
        }

        runInterruptible(Dispatchers.IO) {
            for (qos in 0..2) {
                val header = 0x30 or (qos shl 1)
                val publisherPacketId = 40 + qos
                val payload = "clean-session-qos-$qos"
                publisher.writePacket(header, encode {
                    writeUTF(topic)
                    if (qos > 0) writeShort(publisherPacketId)
                    if (protocol == 5) writeByte(0)
                    write(payload.toByteArray(Charsets.UTF_8))
                })
                when (qos) {
                    1 -> publisher.expectAcknowledgement(0x40, publisherPacketId)
                    2 -> {
                        publisher.expectAcknowledgement(0x50, publisherPacketId)
                        publisher.writePacket(0x62, encode { writeShort(publisherPacketId) })
                        publisher.expectAcknowledgement(0x70, publisherPacketId)
                    }
                }

                val (deliveryHeader, deliveryBody) = subscriber.readPacket()
                assertEquals(header, deliveryHeader, "Delivery must preserve QoS $qos")
                val body = DataInputStream(deliveryBody.inputStream())
                assertEquals(topic, body.readUTF())
                val subscriberPacketId = if (qos > 0) body.readUnsignedShort() else 0
                if (protocol == 5) body.skipNBytes(body.readVariableInteger().toLong())
                assertEquals(payload, body.readAllBytes().decodeToString())
                if (qos > 0) assertTrue(subscriberPacketId > 0, "Delivery must carry a valid packet identifier")

                when (qos) {
                    1 -> subscriber.writePacket(0x40, encode { writeShort(subscriberPacketId) })
                    2 -> {
                        subscriber.writePacket(0x50, encode { writeShort(subscriberPacketId) })
                        subscriber.expectAcknowledgement(0x62, subscriberPacketId)
                        subscriber.writePacket(0x70, encode { writeShort(subscriberPacketId) })
                    }
                }
            }

            for (peer in listOf(publisher, subscriber)) {
                peer.writePacket(0xC0, byteArrayOf())
                val (header, body) = peer.readPacket()
                assertEquals(0xD0, header)
                assertEquals(0, body.size)
            }
        }
    }

    @Test
    fun `durable delivery adds MQTT5 subscription identifiers when the source has no properties`() = withBroker {
        val topic = "qos2/subscription-identifier/empty-source"
        val payload = "source-without-properties"
        val subscriberId = "qos2-subscription-identifier-subscriber"
        val subscriber = connect(subscriberId, 5).first
        subscribe(subscriber, topic, 5)
        val subscriberOwner = owner(subscriberId)
        val publisher = connect("qos2-subscription-identifier-publisher", 4).first
        runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x34, encode {
                writeUTF(topic); writeShort(42); write(payload.toByteArray(Charsets.UTF_8))
            })
            publisher.readAcknowledgement(0x50, 42)
            publisher.writePacket(0x62, encode { writeShort(42) })
            publisher.readAcknowledgement(0x70, 42)
            val delivery = subscriber.readPacket()
            assertEquals(0x32, delivery.first)
            val body = DataInputStream(delivery.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            assertEquals(2, body.readUnsignedByte())
            assertEquals(0x0B, body.readUnsignedByte())
            assertEquals(17, body.readUnsignedByte(),
                "The target's frozen subscription identifier must be added to a property-free source")
            assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
            subscriber.writePacket(0x40, encode { writeShort(packetId) })
        }
        withTimeout(5_000) {
            while (!runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.snapshot(subscriberOwner).outbound.isEmpty()
            }) delay(10)
        }
    }

    @Test
    fun `MQTT5 receive maximum holds a durable second publication until the first PUBACK`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/receive-maximum/one"
            val subscriberId = "qos2-receive-maximum-subscriber"
            val subscriber = connect(subscriberId, 5, receiveMaximum = 1).first
            subscribe(subscriber, topic, 5)
            val subscriberOwner = owner(subscriberId)
            val publisher = connect("qos2-receive-maximum-publisher", 4).first
            val source = owner("qos2-receive-maximum-publisher")
            val sessions = storage.ownedSessionStorage
            val secondProcessed = CompletableDeferred<DurablePublication>()
            val completions = CopyOnWriteArrayList<DurablePublication>()
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) {
                    val publication = invocation.getArgument<DurablePublication>(0)
                    completions += publication
                    if (publication.publication.payload.decodeToString() == "second") {
                        secondProcessed.complete(publication)
                    }
                }
                result
            }.whenever(sessions).completePublication(any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) {
                    val publication = invocation.getArgument<DurablePublication>(0)
                    if (publication.publication.payload.decodeToString() == "second") {
                        secondProcessed.complete(publication)
                    }
                }
                result
            }.whenever(sessions).failPublication(any(), any(), any())

            suspend fun publish(packetId: Int, payload: String) = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x50, packetId)
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readAcknowledgement(0x70, packetId)
            }
            fun readDelivery(payload: String): Int {
                val delivery = subscriber.readPacket()
                assertEquals(0x32, delivery.first)
                val body = DataInputStream(delivery.second.inputStream())
                assertEquals(topic, body.readUTF())
                val packetId = body.readUnsignedShort()
                assertEquals(2, body.readUnsignedByte())
                assertEquals(0x0B, body.readUnsignedByte())
                assertEquals(17, body.readUnsignedByte())
                assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
                return packetId
            }

            publish(41, "first")
            val firstPacketId = runInterruptible(Dispatchers.IO) { readDelivery("first") }
            publish(42, "second")
            // Wait for real dispatcher progress before PING; PUBCOMP alone only
            // proves source release and would permit a false pass before fan-out.
            val secondAttempt = withTimeout(5_000) { secondProcessed.await() }
            val receipts = runInterruptible(Dispatchers.IO) { sessions.snapshot(source).receipts }
            assertEquals(2, receipts.size)
            assertTrue(receipts.all { it.state == InboundQos2State.RELEASED })
            assertEquals("qos2:${receipts.single { it.packetId == 42 }.exchangeId}", secondAttempt.publicationId)
            assertTrue(runInterruptible(Dispatchers.IO) {
                sessions.snapshot(subscriberOwner).outbound.any { it.messageId == firstPacketId }
            }, "The first publication must remain durable while waiting for PUBACK")
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0xC0, byteArrayOf())
                val response = subscriber.readPacket()
                assertEquals(0xD0, response.first,
                    "Receive Maximum=1 must hold the second PUBLISH while the first awaits PUBACK")
                assertEquals(0, response.second.size)
                subscriber.writePacket(0x40, encode { writeShort(firstPacketId) })
                val secondPacketId = readDelivery("second")
                subscriber.writePacket(0x40, encode { writeShort(secondPacketId) })
            }
            withTimeout(5_000) {
                while (completions.size < 2 || !runInterruptible(Dispatchers.IO) {
                    sessions.snapshot(subscriberOwner).outbound.isEmpty()
                }) delay(10)
            }
            assertEquals(receipts.map { "qos2:${it.exchangeId}" }.toSet(),
                completions.map { it.publicationId }.toSet(),
                "Both accepted publications must complete after the subscriber returns its send quota")
            assertEquals(2, completions.size, "Retry must not complete either accepted publication twice")
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0xC0, byteArrayOf())
                assertEquals(0xD0, subscriber.readPacket().first,
                    "The bounded subscriber must remain usable after both acknowledgements")
            }
        }

    @Test
    fun `MQTT5 receive maximum queues ordinary QoS1 delivery durably until PUBACK returns quota`() = withBroker {
        val topic = "qos1/receive-maximum/one"
        val subscriberId = "qos1-receive-maximum-subscriber"
        val subscriber = connect(subscriberId, 5, receiveMaximum = 1).first
        subscribe(subscriber, topic, 5)
        val subscriberOwner = owner(subscriberId)
        val publisher = connect("qos1-receive-maximum-publisher", 4).first
        val sessions = storage.ownedSessionStorage

        suspend fun publish(packetId: Int, payload: String) = runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x32, encode {
                writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
            })
            // QoS 1 source PUBACK follows local acceptance, including the
            // subscriber's durable inflight commit and its send/queue decision.
            publisher.readAcknowledgement(0x40, packetId)
        }
        fun readDelivery(payload: String): Int {
            val delivery = subscriber.readPacket()
            assertEquals(0x32, delivery.first, "A queued first delivery must retain DUP=0")
            val body = DataInputStream(delivery.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            assertEquals(2, body.readUnsignedByte())
            assertEquals(0x0B, body.readUnsignedByte())
            assertEquals(17, body.readUnsignedByte())
            assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
            return packetId
        }

        publish(41, "first")
        val firstPacketId = runInterruptible(Dispatchers.IO) { readDelivery("first") }
        publish(42, "second")
        val accepted = runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound }
        assertEquals(2, accepted.size, "Both source PUBACKs must correspond to durable subscriber acceptance")
        assertEquals(setOf("first", "second"), accepted.map { it.message.payload().toString(Charsets.UTF_8) }.toSet())
        assertTrue(accepted.all { it.actualTopic == topic })
        assertEquals(firstPacketId, accepted.single { it.message.payload().toString(Charsets.UTF_8) == "first" }.messageId)
        val queuedPacketId = accepted.single { it.message.payload().toString(Charsets.UTF_8) == "second" }.messageId

        runInterruptible(Dispatchers.IO) {
            subscriber.writePacket(0xC0, byteArrayOf())
            val response = subscriber.readPacket()
            assertEquals(0xD0, response.first,
                "Receive Maximum=1 must queue ordinary QoS1 delivery while the first PUBLISH awaits PUBACK")
            assertEquals(0, response.second.size)
            subscriber.writePacket(0x40, encode { writeShort(firstPacketId) })
            val secondPacketId = readDelivery("second")
            assertEquals(queuedPacketId, secondPacketId,
                "Returning send quota must deliver the same durably accepted second publication")
            subscriber.writePacket(0x40, encode { writeShort(secondPacketId) })
        }
        withTimeout(5_000) {
            while (!runInterruptible(Dispatchers.IO) {
                sessions.snapshot(subscriberOwner).outbound.isEmpty()
            }) delay(10)
        }
        runInterruptible(Dispatchers.IO) {
            subscriber.writePacket(0xC0, byteArrayOf())
            val response = subscriber.readPacket()
            assertEquals(0xD0, response.first,
                "The subscriber must remain usable after the durable send queue drains exactly once")
            assertEquals(0, response.second.size)
        }
    }

    @Test
    fun `MQTT5 outbound byte budget rejects before source acknowledgement and recovers after PUBACK`() =
        withBroker(maxOutboundBytesPerSession = 2048) {
            val topic = "q/b"
            val firstPayload = "A".repeat(768)
            val secondPayload = "B".repeat(768)
            val rejectedPayload = "C".repeat(768)
            val recoveredPayload = "D".repeat(768)
            val subscriberId = "outbound-byte-budget-subscriber"
            val subscriber = connect(subscriberId, 5, receiveMaximum = 1).first
            subscribe(subscriber, topic, 5)
            val subscriberOwner = owner(subscriberId)
            val publisher = connect("outbound-byte-budget-publisher", 4).first
            val sessions = storage.ownedSessionStorage

            suspend fun publish(peer: Socket, packetId: Int, payload: String) = runInterruptible(Dispatchers.IO) {
                peer.writePacket(0x32, encode {
                    writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
                })
                peer.readAcknowledgement(0x40, packetId)
            }
            fun readDelivery(payload: String): Int {
                val delivery = subscriber.readPacket()
                assertEquals(0x32, delivery.first)
                val body = DataInputStream(delivery.second.inputStream())
                assertEquals(topic, body.readUTF())
                val packetId = body.readUnsignedShort()
                assertEquals(2, body.readUnsignedByte())
                assertEquals(0x0B, body.readUnsignedByte())
                assertEquals(17, body.readUnsignedByte())
                assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
                return packetId
            }

            publish(publisher, 41, firstPayload)
            publish(publisher, 42, secondPayload)
            val firstPacketId = runInterruptible(Dispatchers.IO) { readDelivery(firstPayload) }
            val accepted = runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound }
            assertEquals(2, accepted.size)
            assertEquals(setOf(firstPayload, secondPayload),
                accepted.map { it.message.payload().toString(Charsets.UTF_8) }.toSet())
            assertEquals(firstPacketId,
                accepted.single { it.message.payload().toString(Charsets.UTF_8) == firstPayload }.messageId)
            val queuedPacketId = accepted.single {
                it.message.payload().toString(Charsets.UTF_8) == secondPayload
            }.messageId

            runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x32, encode {
                    writeUTF(topic); writeShort(43); write(rejectedPayload.toByteArray(Charsets.UTF_8))
                })
                try {
                    assertEquals(-1, publisher.getInputStream().read(),
                        "A full target byte budget must close the MQTT4 source without acknowledging rejected work")
                } catch (reset: SocketException) {
                    assertFalse(publisher.isClosed, "Only a remote close may satisfy the rejection assertion")
                }
                subscriber.writePacket(0xC0, byteArrayOf())
                val response = subscriber.readPacket()
                assertEquals(0xD0, response.first, "Capacity rejection must preserve the target connection")
                assertEquals(0, response.second.size)
            }
            val afterRejection = runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound }
            assertEquals(accepted.map { it.messageId to it.message.payload().toString(Charsets.UTF_8) }.toSet(),
                afterRejection.map { it.messageId to it.message.payload().toString(Charsets.UTF_8) }.toSet(),
                "Rejected work must leave both accepted records and packet identities intact")

            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0x40, encode { writeShort(firstPacketId) })
                val secondPacketId = readDelivery(secondPayload)
                assertEquals(queuedPacketId, secondPacketId)
                subscriber.writePacket(0x40, encode { writeShort(secondPacketId) })
            }
            withTimeout(5_000) {
                while (!runInterruptible(Dispatchers.IO) {
                    sessions.snapshot(subscriberOwner).outbound.isEmpty()
                }) delay(10)
            }

            val recoveredPublisher = connect("outbound-byte-budget-recovered-publisher", 4).first
            publish(recoveredPublisher, 44, recoveredPayload)
            runInterruptible(Dispatchers.IO) {
                val recoveredPacketId = readDelivery(recoveredPayload)
                subscriber.writePacket(0x40, encode { writeShort(recoveredPacketId) })
            }
            withTimeout(5_000) {
                while (!runInterruptible(Dispatchers.IO) {
                    sessions.snapshot(subscriberOwner).outbound.isEmpty()
                }) delay(10)
            }
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0xC0, byteArrayOf())
                val response = subscriber.readPacket()
                assertEquals(0xD0, response.first, "Acknowledgements must release byte capacity for later delivery")
                assertEquals(0, response.second.size)
            }
        }

    @Test
    fun `MQTT5 queued message expiry removes durable work without returning occupied send quota`() = withBroker {
        val topic = "qos1/receive-maximum/queued-expiry"
        val subscriberId = "qos1-queued-expiry-subscriber"
        val subscriber = connect(subscriberId, 5, receiveMaximum = 1).first
        subscribe(subscriber, topic, 5)
        val subscriberOwner = owner(subscriberId)
        val publisher = connect("qos1-queued-expiry-publisher", 5).first
        val sessions = storage.ownedSessionStorage

        suspend fun publish(packetId: Int, payload: String, expirySeconds: Int? = null) = runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x32, encode {
                writeUTF(topic)
                writeShort(packetId)
                writeByte(if (expirySeconds == null) 0 else 5)
                expirySeconds?.let { writeByte(0x02); writeInt(it) }
                write(payload.toByteArray(Charsets.UTF_8))
            })
            val acknowledgement = publisher.readPacket()
            assertEquals(0x40, acknowledgement.first)
            val body = DataInputStream(acknowledgement.second.inputStream())
            assertEquals(packetId, body.readUnsignedShort())
            if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
            if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
            assertEquals(0, body.available())
        }
        fun readDelivery(payload: String, expirySeconds: Long? = null): Int {
            val delivery = subscriber.readPacket()
            assertEquals(0x32, delivery.first, "Only a new, unexpired QoS1 publication may be delivered")
            val body = DataInputStream(delivery.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            val propertyLength = body.readUnsignedByte()
            val properties = DataInputStream(ByteArray(propertyLength).also(body::readFully).inputStream())
            var deliveredExpiry: Long? = null
            val identifiers = mutableListOf<Int>()
            while (properties.available() > 0) {
                when (val id = properties.readUnsignedByte()) {
                    0x02 -> deliveredExpiry = Integer.toUnsignedLong(properties.readInt())
                    0x0B -> identifiers += properties.readUnsignedByte()
                    else -> error("Unexpected delivery property $id")
                }
            }
            assertEquals(expirySeconds, deliveredExpiry)
            assertEquals(listOf(17), identifiers)
            assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
            return packetId
        }
        fun pingWithoutDelivery() {
            subscriber.writePacket(0xC0, byteArrayOf())
            val response = subscriber.readPacket()
            assertEquals(0xD0, response.first,
                "Queued expiry must preserve the connected subscriber and the first unacknowledged publication's quota")
            assertEquals(0, response.second.size)
        }

        publish(41, "first", expirySeconds = 1)
        val firstPacketId = runInterruptible(Dispatchers.IO) { readDelivery("first", expirySeconds = 1) }
        publish(42, "expired-second", expirySeconds = 1)
        val accepted = runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound }
        assertEquals(2, accepted.size, "Both source PUBACKs must follow durable subscriber acceptance")
        assertEquals(setOf("first", "expired-second"),
            accepted.map { it.message.payload().toString(Charsets.UTF_8) }.toSet())
        runInterruptible(Dispatchers.IO) { pingWithoutDelivery() }

        // Leave the first exchange unacknowledged. Existing maintenance must
        // remove expired queued work without waiting for another publish or ACK.
        withTimeout(6_000) {
            while (runInterruptible(Dispatchers.IO) {
                sessions.snapshot(subscriberOwner).outbound.any {
                    it.message.payload().toString(Charsets.UTF_8) == "expired-second"
                }
            }) {
                runInterruptible(Dispatchers.IO) { pingWithoutDelivery() }
                delay(250)
            }
        }
        val afterExpiry = runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner) }
        assertTrue(afterExpiry.online)
        val firstAfterExpiry = afterExpiry.outbound.single()
        assertEquals(firstPacketId, firstAfterExpiry.messageId)
        assertEquals("first", firstAfterExpiry.message.payload().toString(Charsets.UTF_8))
        assertEquals(InflightStatus.WAITING_FOR_PUBACK, firstAfterExpiry.status)
        assertTrue(requireNotNull(firstAfterExpiry.expiresAtMillis) <= System.currentTimeMillis(),
            "An already sent publication must retain its exchange and quota after its message expiry deadline")

        publish(43, "third")
        val queued = runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound }
        assertEquals(2, queued.size)
        assertEquals(setOf("first", "third"), queued.map { it.message.payload().toString(Charsets.UTF_8) }.toSet())
        val thirdPacketId = queued.single { it.message.payload().toString(Charsets.UTF_8) == "third" }.messageId
        runInterruptible(Dispatchers.IO) {
            pingWithoutDelivery()
            subscriber.writePacket(0x40, encode { writeShort(firstPacketId) })
            assertEquals(thirdPacketId, readDelivery("third"),
                "Returning the first publication's quota must skip expired work and deliver the durably queued third publication")
            subscriber.writePacket(0x40, encode { writeShort(thirdPacketId) })
        }
        withTimeout(5_000) {
            while (!runInterruptible(Dispatchers.IO) {
                sessions.snapshot(subscriberOwner).outbound.isEmpty()
            }) delay(10)
        }
        runInterruptible(Dispatchers.IO) { pingWithoutDelivery() }
    }

    @ParameterizedTest
    @ValueSource(ints = [1, 2])
    fun `MQTT5 reconnect applies the new receive maximum while preserving outbound exchanges`(qos: Int) = withBroker {
        val topic = "reconnect/receive-maximum/value"
        val clientId = "reconnect-receive-maximum-subscriber"
        val subscriber = connect(clientId, 5, receiveMaximum = if (qos == 2) 3 else 2).first
        subscribe(subscriber, topic, 5, qos = qos)
        val previousOwner = owner(clientId)
        val publisher = connect("reconnect-receive-maximum-publisher", 4).first
        val sessions = storage.ownedSessionStorage

        suspend fun publish(packetId: Int, payload: String) = runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x34, encode {
                writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
            })
            publisher.readAcknowledgement(0x50, packetId)
            publisher.writePacket(0x62, encode { writeShort(packetId) })
            publisher.readAcknowledgement(0x70, packetId)
        }
        fun readDelivery(packet: Pair<Int, ByteArray>, duplicate: Boolean): Pair<Int, String> {
            assertEquals(0x30 or (qos shl 1) or (if (duplicate) 8 else 0), packet.first,
                "A restored PUBLISH must retain its QoS and set DUP")
            val body = DataInputStream(packet.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            assertEquals(2, body.readUnsignedByte())
            assertEquals(0x0B, body.readUnsignedByte())
            assertEquals(17, body.readUnsignedByte())
            return packetId to String(body.readAllBytes(), Charsets.UTF_8)
        }
        fun readPubrel(packet: Pair<Int, ByteArray>, packetId: Int) {
            assertEquals(0x62, packet.first)
            val body = DataInputStream(packet.second.inputStream())
            assertEquals(packetId, body.readUnsignedShort())
            if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
            if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
            assertEquals(0, body.available())
        }
        fun pingWithoutDelivery(peer: Socket) {
            peer.writePacket(0xC0, byteArrayOf())
            val response = peer.readPacket()
            assertEquals(0xD0, response.first,
                "The reconnected subscriber must receive only one PUBLISH before returning its new connection's quota")
            assertEquals(0, response.second.size)
        }

        val original = linkedMapOf<String, Int>()
        for (index in 1..2) {
            val payload = "unacknowledged-$index"
            publish(40 + index, payload)
            val delivery = runInterruptible(Dispatchers.IO) { readDelivery(subscriber.readPacket(), duplicate = false) }
            assertEquals(payload, delivery.second)
            original[payload] = delivery.first
        }
        assertEquals(2, original.values.toSet().size)
        val releasePacketId = if (qos == 2) {
            publish(43, "release-only")
            val delivery = runInterruptible(Dispatchers.IO) { readDelivery(subscriber.readPacket(), duplicate = false) }
            assertEquals("release-only", delivery.second)
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0x50, encode { writeShort(delivery.first) })
                readPubrel(subscriber.readPacket(), delivery.first)
            }
            delivery.first
        } else null
        val expectedIds = original.values.toSet() + listOfNotNull(releasePacketId)
        val beforeClose = runInterruptible(Dispatchers.IO) { sessions.snapshot(previousOwner).outbound }
        assertEquals(expectedIds, beforeClose.map { it.messageId }.toSet())
        if (releasePacketId != null) {
            assertEquals(InflightStatus.WAITING_FOR_PUBCOMP,
                beforeClose.single { it.messageId == releasePacketId }.status)
        }
        disconnect(subscriber, previousOwner)

        // The helper waits for the full CONNECT chain, including every restored
        // outbound attempt. PING therefore cannot precede an unattempted replay.
        val replacement = connect(clientId, 5, receiveMaximum = 1)
        assertTrue(replacement.second)
        val currentOwner = owner(clientId)
        assertEquals(previousOwner.sessionId, currentOwner.sessionId)
        assertNotEquals(previousOwner.connectionId, currentOwner.connectionId)
        assertTrue(currentOwner.epoch > previousOwner.epoch)
        val restored = runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound }
        assertEquals(expectedIds, restored.map { it.messageId }.toSet())
        val replayed = mutableListOf<Pair<Int, String>>()
        val released = mutableSetOf<Int>()
        runInterruptible(Dispatchers.IO) {
            // Neither stored-map order nor PUBREL/PUBLISH wire order is assumed.
            repeat(if (qos == 2) 2 else 1) {
                val packet = replacement.first.readPacket()
                if (packet.first == 0x62) {
                    val id = requireNotNull(releasePacketId)
                    readPubrel(packet, id)
                    assertTrue(released.add(id), "A restored PUBREL must appear only once")
                } else replayed += readDelivery(packet, duplicate = true)
            }
            pingWithoutDelivery(replacement.first)
        }
        assertEquals(listOfNotNull(releasePacketId).toSet(), released,
            "A pending PUBREL must recover alongside the PUBLISH without consuming its new send quota")
        val firstReplay = replayed.single()
        assertEquals(original.getValue(firstReplay.second), firstReplay.first)
        if (qos == 1) {
            runInterruptible(Dispatchers.IO) {
                replacement.first.writePacket(0x40, encode { writeShort(firstReplay.first) })
            }
        } else {
            runInterruptible(Dispatchers.IO) {
                replacement.first.writePacket(0x50, encode { writeShort(firstReplay.first) })
                readPubrel(replacement.first.readPacket(), firstReplay.first)
            }
            val waiting = runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound }
            assertEquals(InflightStatus.WAITING_FOR_PUBCOMP,
                waiting.single { it.messageId == firstReplay.first }.status)
            assertEquals(InflightStatus.WAITING_FOR_PUBCOMP,
                waiting.single { it.messageId == releasePacketId }.status)
            // Replay already used the restored subscription. SUBACK for the same
            // unretained filter fences the PUBREC actor tail, including its drain.
            subscribe(replacement.first, topic, 5, qos = qos)
            runInterruptible(Dispatchers.IO) {
                pingWithoutDelivery(replacement.first)
                replacement.first.writePacket(0x70, encode { writeShort(firstReplay.first) })
            }
        }

        val secondReplay = runInterruptible(Dispatchers.IO) { readDelivery(replacement.first.readPacket(), duplicate = true) }
        assertEquals(original.keys - firstReplay.second, setOf(secondReplay.second))
        assertEquals(original.getValue(secondReplay.second), secondReplay.first)
        runInterruptible(Dispatchers.IO) {
            if (qos == 1) replacement.first.writePacket(0x40, encode { writeShort(secondReplay.first) })
            else {
                replacement.first.writePacket(0x50, encode { writeShort(secondReplay.first) })
                readPubrel(replacement.first.readPacket(), secondReplay.first)
                replacement.first.writePacket(0x70, encode { writeShort(secondReplay.first) })
            }
        }
        if (releasePacketId != null) {
            withTimeout(5_000) {
                while (runInterruptible(Dispatchers.IO) {
                    sessions.snapshot(currentOwner).outbound.map { it.messageId }.toSet() != setOf(releasePacketId)
                }) delay(10)
            }
            runInterruptible(Dispatchers.IO) {
                pingWithoutDelivery(replacement.first)
                replacement.first.writePacket(0x70, encode { writeShort(releasePacketId) })
            }
        }
        withTimeout(5_000) {
            while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() }) delay(10)
        }
        runInterruptible(Dispatchers.IO) { pingWithoutDelivery(replacement.first) }
    }

    @ParameterizedTest
    @ValueSource(ints = [1, 2])
    fun `MQTT5 repeated reconnect preserves original PUBLISH order when a new packet identifier is lower`(qos: Int) = withBroker {
        val topic = "reconnect/original-publish-order"
        val clientId = "original-publish-order-subscriber"
        val subscriber = connect(clientId, 5).first
        subscribe(subscriber, topic, 5, qos = qos)
        val publisher = connect("original-publish-order-publisher", 4).first
        val sessions = storage.ownedSessionStorage

        fun readDelivery(peer: Socket, payload: String, duplicate: Boolean): Int {
            val packet = peer.readPacket()
            assertEquals(0x30 or (qos shl 1) or (if (duplicate) 8 else 0), packet.first,
                "Reconnect must preserve the PUBLISH QoS and retransmit with DUP")
            val body = DataInputStream(packet.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            assertEquals(2, body.readUnsignedByte())
            assertEquals(0x0B, body.readUnsignedByte())
            assertEquals(17, body.readUnsignedByte())
            assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8),
                "Retransmission must follow the original wire order rather than packet identifier order")
            return packetId
        }

        suspend fun publish(peer: Socket, packetId: Int, payload: String): Int = runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x30 or (qos shl 1), encode {
                writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
            })
            if (qos == 1) publisher.readAcknowledgement(0x40, packetId)
            else {
                publisher.readAcknowledgement(0x50, packetId)
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readAcknowledgement(0x70, packetId)
            }
            readDelivery(peer, payload, duplicate = false)
        }

        suspend fun acknowledge(peer: Socket, packetId: Int) = runInterruptible(Dispatchers.IO) {
            if (qos == 1) peer.writePacket(0x40, encode { writeShort(packetId) })
            else {
                peer.writePacket(0x50, encode { writeShort(packetId) })
                val release = peer.readPacket()
                assertEquals(0x62, release.first)
                val body = DataInputStream(release.second.inputStream())
                assertEquals(packetId, body.readUnsignedShort())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                assertEquals(0, body.available())
                peer.writePacket(0x70, encode { writeShort(packetId) })
            }
        }

        // The first network connection sends 1 then 2. Completing 1 leaves the older 2.
        val completed = publish(subscriber, 41, "completed-prefix")
        val older = publish(subscriber, 42, "older-unacknowledged")
        assertEquals(1, completed)
        assertEquals(2, older)
        acknowledge(subscriber, completed)
        val firstOwner = owner(clientId)
        withTimeout(5_000) {
            while (runInterruptible(Dispatchers.IO) {
                sessions.snapshot(firstOwner).outbound.any { it.messageId == completed }
            }) delay(10)
        }
        disconnect(subscriber, firstOwner)

        val replacement = connect(clientId, 5)
        assertTrue(replacement.second)
        assertEquals(older, runInterruptible(Dispatchers.IO) {
            readDelivery(replacement.first, "older-unacknowledged", duplicate = true)
        })
        val newer = publish(replacement.first, 43, "newer-unacknowledged")
        assertEquals(1, newer, "The replacement connection may reuse the now available lower identifier")
        val replacementOwner = owner(clientId)
        assertEquals(firstOwner.sessionId, replacementOwner.sessionId)
        disconnect(replacement.first, replacementOwner)

        val restored = connect(clientId, 5)
        assertTrue(restored.second)
        val restoredOwner = owner(clientId)
        assertEquals(firstOwner.sessionId, restoredOwner.sessionId)
        runInterruptible(Dispatchers.IO) {
            assertEquals(older, readDelivery(restored.first, "older-unacknowledged", duplicate = true))
            assertEquals(newer, readDelivery(restored.first, "newer-unacknowledged", duplicate = true))
        }
        acknowledge(restored.first, older)
        acknowledge(restored.first, newer)
        withTimeout(5_000) {
            while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(restoredOwner).outbound.isEmpty() }) delay(10)
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [1, 2])
    fun `MQTT5 partial replay windows preserve PUBLISH order across repeated reconnect and durable delivery`(qos: Int) =
        withBroker(spyOwnedStorage = true) {
            val topic = "reconnect/partial-replay-window"
            val clientId = "partial-replay-window-subscriber"
            val subscriber = connect(clientId, 5).first
            subscribe(subscriber, topic, 5, qos = qos)
            val publisher = connect("partial-replay-window-publisher", 4).first
            val source = owner("partial-replay-window-publisher")
            val sessions = storage.ownedSessionStorage
            val thirdRetried = CompletableDeferred<DurablePublication>()
            val thirdCompleted = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) {
                    val publication = invocation.getArgument<DurablePublication>(0)
                    if (publication.publication.payload.decodeToString() == "durable-third") {
                        thirdRetried.complete(publication)
                    }
                }
                result
            }.whenever(sessions).failPublication(any(), any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) {
                    val publication = invocation.getArgument<DurablePublication>(0)
                    if (publication.publication.payload.decodeToString() == "durable-third") {
                        thirdCompleted.complete(publication)
                    }
                }
                result
            }.whenever(sessions).completePublication(any(), any())

            suspend fun publish(packetId: Int, payload: String) = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x50, packetId)
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readAcknowledgement(0x70, packetId)
            }
            fun readDelivery(peer: Socket, payload: String, duplicate: Boolean): Int {
                val packet = peer.readPacket()
                assertEquals(0x30 or (qos shl 1) or (if (duplicate) 8 else 0), packet.first)
                val body = DataInputStream(packet.second.inputStream())
                assertEquals(topic, body.readUTF())
                val packetId = body.readUnsignedShort()
                assertEquals(2, body.readUnsignedByte())
                assertEquals(0x0B, body.readUnsignedByte())
                assertEquals(17, body.readUnsignedByte())
                assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8),
                    "Every pending original PUBLISH must precede a later durable publication")
                return packetId
            }
            fun pingWithoutDelivery(peer: Socket) {
                peer.writePacket(0xC0, byteArrayOf())
                val ping = peer.readPacket()
                assertEquals(0xD0, ping.first, "Receive Maximum=1 must prevent a second PUBLISH before terminal ACK")
                assertEquals(0, ping.second.size)
            }
            suspend fun acknowledge(peer: Socket, packetId: Int) = runInterruptible(Dispatchers.IO) {
                if (qos == 1) peer.writePacket(0x40, encode { writeShort(packetId) })
                else {
                    peer.writePacket(0x50, encode { writeShort(packetId) })
                    val release = peer.readPacket()
                    assertEquals(0x62, release.first)
                    val body = DataInputStream(release.second.inputStream())
                    assertEquals(packetId, body.readUnsignedShort())
                    if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                    if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                    assertEquals(0, body.available())
                    pingWithoutDelivery(peer)
                    peer.writePacket(0x70, encode { writeShort(packetId) })
                }
            }

            publish(91, "original-first")
            val firstId = runInterruptible(Dispatchers.IO) {
                readDelivery(subscriber, "original-first", duplicate = false)
            }
            publish(92, "original-second")
            val secondId = runInterruptible(Dispatchers.IO) {
                readDelivery(subscriber, "original-second", duplicate = false)
            }
            assertNotEquals(firstId, secondId)
            val firstOwner = owner(clientId)
            disconnect(subscriber, firstOwner)

            val replacement = connect(clientId, 5, receiveMaximum = 1)
            assertTrue(replacement.second)
            assertEquals(firstId, runInterruptible(Dispatchers.IO) {
                readDelivery(replacement.first, "original-first", duplicate = true)
            })
            publish(93, "durable-third")
            // Source PUBCOMP alone precedes dispatch. A real failed attempt proves
            // C has reached the subscriber while the replayed A occupies its quota.
            val retry = withTimeout(5_000) { thirdRetried.await() }
            val receipt = runInterruptible(Dispatchers.IO) {
                sessions.snapshot(source).receipts.single { it.packetId == 93 }
            }
            assertEquals("qos2:${receipt.exchangeId}", retry.publicationId)
            runInterruptible(Dispatchers.IO) { pingWithoutDelivery(replacement.first) }
            val replacementOwner = owner(clientId)
            assertEquals(firstOwner.sessionId, replacementOwner.sessionId)
            disconnect(replacement.first, replacementOwner)

            val restored = connect(clientId, 5, receiveMaximum = 1)
            assertTrue(restored.second)
            val restoredOwner = owner(clientId)
            assertEquals(firstOwner.sessionId, restoredOwner.sessionId)
            assertEquals(firstId, runInterruptible(Dispatchers.IO) {
                readDelivery(restored.first, "original-first", duplicate = true)
            })
            runInterruptible(Dispatchers.IO) { pingWithoutDelivery(restored.first) }
            acknowledge(restored.first, firstId)
            assertEquals(secondId, runInterruptible(Dispatchers.IO) {
                readDelivery(restored.first, "original-second", duplicate = true)
            })
            runInterruptible(Dispatchers.IO) { pingWithoutDelivery(restored.first) }
            acknowledge(restored.first, secondId)
            val thirdId = runInterruptible(Dispatchers.IO) {
                readDelivery(restored.first, "durable-third", duplicate = false)
            }
            acknowledge(restored.first, thirdId)
            assertEquals(retry.publicationId, withTimeout(5_000) { thirdCompleted.await() }.publicationId)
            withTimeout(5_000) {
                while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(restoredOwner).outbound.isEmpty() }) delay(10)
            }
            runInterruptible(Dispatchers.IO) { pingWithoutDelivery(restored.first) }
        }

    @Test
    fun `MQTT5 repeated reconnect preserves PUBREL order from first PUBREC despite duplicate acknowledgements`() = withBroker {
        val topic = "reconnect/original-pubrel-order"
        val clientId = "original-pubrel-order-subscriber"
        val subscriber = connect(clientId, 5).first
        subscribe(subscriber, topic, 5, qos = 2)
        val publisher = connect("original-pubrel-order-publisher", 4).first
        val sessions = storage.ownedSessionStorage

        suspend fun publish(packetId: Int, payload: String): Int = runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x34, encode {
                writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
            })
            publisher.readAcknowledgement(0x50, packetId)
            publisher.writePacket(0x62, encode { writeShort(packetId) })
            publisher.readAcknowledgement(0x70, packetId)
            val delivery = subscriber.readPacket()
            assertEquals(0x34, delivery.first)
            val body = DataInputStream(delivery.second.inputStream())
            assertEquals(topic, body.readUTF())
            val id = body.readUnsignedShort()
            assertEquals(2, body.readUnsignedByte())
            assertEquals(0x0B, body.readUnsignedByte())
            assertEquals(17, body.readUnsignedByte())
            assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
            id
        }

        val first = publish(51, "published-first")
        val second = publish(52, "published-second")
        assertEquals(1, first)
        assertEquals(2, second)
        runInterruptible(Dispatchers.IO) {
            // Deliberately out-of-order PUBREC is robustness coverage; the legal
            // prior-PUBLISH-acknowledged-before-replay test proves normative order.
            // PUBREL has its own order: the first PUBREC for B precedes that for A.
            // The duplicate PUBREC must not move B behind A in the recovery order.
            for (packetId in listOf(second, first, second)) {
                subscriber.writePacket(0x50, encode { writeShort(packetId) })
                subscriber.readAcknowledgement(0x62, packetId)
            }
        }
        val firstOwner = owner(clientId)
        disconnect(subscriber, firstOwner)

        suspend fun assertReleaseOrder(peer: Socket) = runInterruptible(Dispatchers.IO) {
            peer.readAcknowledgement(0x62, second)
            peer.readAcknowledgement(0x62, first)
            peer.writePacket(0xC0, byteArrayOf())
            val ping = peer.readPacket()
            assertEquals(0xD0, ping.first,
                "Both pending PUBREL packets must bypass Receive Maximum=1 without replaying PUBLISH")
            assertEquals(0, ping.second.size)
        }

        val replacement = connect(clientId, 5, receiveMaximum = 1)
        assertTrue(replacement.second)
        assertReleaseOrder(replacement.first)
        val replacementOwner = owner(clientId)
        assertEquals(firstOwner.sessionId, replacementOwner.sessionId)
        disconnect(replacement.first, replacementOwner)

        val restored = connect(clientId, 5, receiveMaximum = 1)
        assertTrue(restored.second)
        assertReleaseOrder(restored.first)
        val restoredOwner = owner(clientId)
        assertEquals(firstOwner.sessionId, restoredOwner.sessionId)
        runInterruptible(Dispatchers.IO) {
            restored.first.writePacket(0x70, encode { writeShort(second) })
            restored.first.writePacket(0x70, encode { writeShort(first) })
        }
        withTimeout(5_000) {
            while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(restoredOwner).outbound.isEmpty() }) delay(10)
        }
    }

    @Test
    fun `MQTT5 completing a restored PUBREL does not return quota consumed by another replayed PUBLISH`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "reconnect/pubrel-send-quota"
            val clientId = "restored-pubrel-quota-subscriber"
            val subscriber = connect(clientId, 5).first
            subscribe(subscriber, topic, 5, qos = 2)
            val publisher = connect("restored-pubrel-quota-publisher", 4).first
            val sessions = storage.ownedSessionStorage
            val thirdProcessed = CompletableDeferred<DurablePublication>()
            val thirdAttempts = CopyOnWriteArrayList<DurablePublication>()
            fun recordThirdAttempt(publication: DurablePublication) {
                if (publication.publication.payload.decodeToString() == "third") {
                    thirdAttempts += publication
                    thirdProcessed.complete(publication)
                }
            }
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) recordThirdAttempt(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) recordThirdAttempt(invocation.getArgument(0))
                result
            }.whenever(sessions).failPublication(any(), any(), any())

            suspend fun publish(packetId: Int, payload: String) = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x50, packetId)
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readAcknowledgement(0x70, packetId)
            }
            fun readDelivery(packet: Pair<Int, ByteArray>, payload: String, duplicate: Boolean): Int {
                assertEquals(if (duplicate) 0x3C else 0x34, packet.first)
                val body = DataInputStream(packet.second.inputStream())
                assertEquals(topic, body.readUTF())
                val packetId = body.readUnsignedShort()
                assertEquals(2, body.readUnsignedByte())
                assertEquals(0x0B, body.readUnsignedByte())
                assertEquals(17, body.readUnsignedByte())
                assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
                return packetId
            }
            fun readRelease(packet: Pair<Int, ByteArray>, packetId: Int) {
                assertEquals(0x62, packet.first)
                val body = DataInputStream(packet.second.inputStream())
                assertEquals(packetId, body.readUnsignedShort())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                assertEquals(0, body.available())
            }
            fun pingWithoutDelivery(peer: Socket) {
                peer.writePacket(0xC0, byteArrayOf())
                val response = peer.readPacket()
                assertEquals(0xD0, response.first,
                    "Completing a quota-free restored PUBREL must not admit PUBLISH while another exchange occupies the send quota")
                assertEquals(0, response.second.size)
            }

            publish(61, "release-only")
            val releasedId = runInterruptible(Dispatchers.IO) {
                readDelivery(subscriber.readPacket(), "release-only", duplicate = false)
            }
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0x50, encode { writeShort(releasedId) })
                readRelease(subscriber.readPacket(), releasedId)
            }
            publish(62, "occupies-quota")
            val pendingId = runInterruptible(Dispatchers.IO) {
                readDelivery(subscriber.readPacket(), "occupies-quota", duplicate = false)
            }
            assertNotEquals(releasedId, pendingId)
            val previousOwner = owner(clientId)
            disconnect(subscriber, previousOwner)

            val replacement = connect(clientId, 5, receiveMaximum = 1)
            assertTrue(replacement.second)
            val currentOwner = owner(clientId)
            assertEquals(previousOwner.sessionId, currentOwner.sessionId)
            runInterruptible(Dispatchers.IO) {
                var releases = 0
                var publications = 0
                // PUBREL and PUBLISH have independent orders; either may be first.
                repeat(2) {
                    val packet = replacement.first.readPacket()
                    if (packet.first == 0x62) {
                        readRelease(packet, releasedId)
                        releases++
                    } else {
                        assertEquals(pendingId, readDelivery(packet, "occupies-quota", duplicate = true))
                        publications++
                    }
                }
                assertEquals(1, releases)
                assertEquals(1, publications)
                replacement.first.writePacket(0x70, encode { writeShort(releasedId) })
            }
            // SUBACK fences the PUBCOMP actor tail, including connection quota updates.
            subscribe(replacement.first, topic, 5, qos = 2)
            assertEquals(setOf(pendingId), runInterruptible(Dispatchers.IO) {
                sessions.snapshot(currentOwner).outbound.map { it.messageId }.toSet()
            })
            publish(63, "third")
            // Both success and retry pass through a real dispatcher attempt, so an
            // immediate PING cannot hide a PUBLISH that has not reached fan-out yet.
            withTimeout(5_000) { thirdProcessed.await() }
            runInterruptible(Dispatchers.IO) { pingWithoutDelivery(replacement.first) }

            runInterruptible(Dispatchers.IO) {
                replacement.first.writePacket(0x50, encode { writeShort(pendingId) })
                readRelease(replacement.first.readPacket(), pendingId)
            }
            val previousAttempt = thirdAttempts.maxOf { it.attempt }
            withTimeout(5_000) {
                while (thirdAttempts.none { it.attempt > previousAttempt }) delay(10)
            }
            runInterruptible(Dispatchers.IO) {
                pingWithoutDelivery(replacement.first)
                replacement.first.writePacket(0x70, encode { writeShort(pendingId) })
                val thirdId = readDelivery(replacement.first.readPacket(), "third", duplicate = false)
                replacement.first.writePacket(0x50, encode { writeShort(thirdId) })
                readRelease(replacement.first.readPacket(), thirdId)
                replacement.first.writePacket(0x70, encode { writeShort(thirdId) })
            }
            withTimeout(5_000) {
                while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() }) delay(10)
            }
        }

    @Test
    fun `MQTT5 reconnect sends every restored PUBLISH before a concurrently admitted ordinary delivery`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "reconnect/replay-before-new-delivery"
            val clientId = "replay-before-new-delivery-subscriber"
            val subscriber = connect(clientId, 5).first
            subscribe(subscriber, topic, 5)
            val publisher = connect("replay-before-new-delivery-publisher", 4).first
            val sessions = storage.ownedSessionStorage

            fun readDelivery(peer: Socket, payload: String, duplicate: Boolean, subscriptionIdentifier: Boolean = true): Int {
                val delivery = peer.readPacket()
                val body = DataInputStream(delivery.second.inputStream())
                assertEquals(topic, body.readUTF())
                val packetId = body.readUnsignedShort()
                val properties = ByteArray(body.readUnsignedByte()).also(body::readFully)
                assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8),
                    "A delivery admitted during replay must follow every originally sent PUBLISH")
                if (subscriptionIdentifier) assertEquals(listOf(0x0B, 17), properties.map { it.toInt() and 0xFF })
                else assertEquals(0, properties.size)
                assertEquals(if (duplicate) 0x3A else 0x32, delivery.first)
                return packetId
            }

            suspend fun publish(packetId: Int, payload: String): Int = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x32, encode {
                    writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x40, packetId)
                readDelivery(subscriber, payload, duplicate = false)
            }
            val firstId = publish(71, "restored-first")
            val secondId = publish(72, "restored-second")
            val previousOwner = owner(clientId)
            disconnect(subscriber, previousOwner)

            val replayCommitted = CountDownLatch(1)
            val allowReplayResponse = CountDownLatch(1)
            val holdFirstReplay = AtomicBoolean(true)
            val connectionReady = CompletableDeferred<Unit>()
            val ready = ReplayConnectionReadyHandler(clientId, connectionReady)
            val registry = Application.handlerRegistry
            registry.register(MessageType.CONNECT, ready, HandlerPosition.LAST)
            doAnswer { invocation ->
                val result = invocation.callRealMethod()
                if (holdFirstReplay.compareAndSet(true, false)) {
                    replayCommitted.countDown()
                    check(allowReplayResponse.await(15, TimeUnit.SECONDS)) {
                        "The test must release the first replay after queueing the concurrent delivery"
                    }
                }
                result
            }.whenever(sessions).saveInflight(argThat {
                clientId == previousOwner.clientId && sessionId == previousOwner.sessionId && epoch > previousOwner.epoch
            }, eq(InflightDirection.OUTBOUND), argThat { messageId == firstId && retryCount > 0 })
            try {
                // Read CONNACK separately while the full CONNECT chain is held at replay.
                val replacement = runInterruptible(Dispatchers.IO) {
                    Socket("127.0.0.1", port).apply {
                        soTimeout = 5_000
                        peers.add(this)
                        getOutputStream().apply {
                            write(mqtt5ConnectPacket(clientId, byteArrayOf(0x11, 0, 0, 0, 60)))
                            flush()
                        }
                        val connack = readPacket()
                        assertEquals(0x20, connack.first)
                        assertEquals(1, connack.second[0].toInt())
                        assertEquals(0, connack.second[1].toInt())
                    }
                }
                assertTrue(runInterruptible(Dispatchers.IO) { replayCommitted.await(5, TimeUnit.SECONDS) },
                    "The restored first PUBLISH must hold the owned writer before admitting a new delivery")
                val runtime = requireNotNull(Application.clientManager.getClient(clientId))
                // Use the existing public outbound seam; all ordering assertions remain
                // at the real TCP peer, independently of the runtime's map or queue.
                val concurrentWrite = runtime.publishMessageFuture(
                    JsonPublishMessage(73, 1, false, false, topic,
                        "concurrent-new".toByteArray(Charsets.UTF_8)).toMqttPublishMessage(),
                    MqttQoS.AT_LEAST_ONCE
                )
                val queued = CompletableDeferred<Unit>()
                runtime.clientScope.launch { queued.complete(Unit) }
                withTimeout(5_000) { queued.await() }
                assertFalse(concurrentWrite.isComplete,
                    "The new writer must be waiting behind the physically blocked replay")
                allowReplayResponse.countDown()
                withTimeout(5_000) { connectionReady.await() }
                val newId = runInterruptible(Dispatchers.IO) {
                    assertEquals(firstId, readDelivery(replacement, "restored-first", duplicate = true))
                    assertEquals(secondId, readDelivery(replacement, "restored-second", duplicate = true))
                    readDelivery(replacement, "concurrent-new", duplicate = false, subscriptionIdentifier = false)
                }
                assertEquals(newId, concurrentWrite.coAwait())
                assertNotEquals(firstId, newId)
                assertNotEquals(secondId, newId)
                val currentOwner = owner(clientId)
                assertEquals(previousOwner.sessionId, currentOwner.sessionId)
                runInterruptible(Dispatchers.IO) {
                    for (packetId in listOf(firstId, secondId, newId)) {
                        replacement.writePacket(0x40, encode { writeShort(packetId) })
                    }
                }
                withTimeout(5_000) {
                    while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() }) delay(10)
                }
            } finally {
                allowReplayResponse.countDown()
                registry.unregister(MessageType.CONNECT, ready)
            }
        }

    @Test
    fun `MQTT5 reconnect preserves older PUBREL order when a prior PUBLISH is acknowledged before replay`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "reconnect/pubrel-before-new-acknowledgement"
            val clientId = "pubrel-before-new-acknowledgement-subscriber"
            val subscriber = connect(clientId, 5).first
            subscribe(subscriber, topic, 5, qos = 2)
            val publisher = connect("pubrel-before-new-acknowledgement-publisher", 4).first
            val sessions = storage.ownedSessionStorage

            fun readDelivery(packet: Pair<Int, ByteArray>, payload: String, qos: Int, duplicate: Boolean): Int {
                assertEquals(0x30 or (qos shl 1) or (if (duplicate) 8 else 0), packet.first)
                val body = DataInputStream(packet.second.inputStream())
                assertEquals(topic, body.readUTF())
                val packetId = body.readUnsignedShort()
                assertEquals(2, body.readUnsignedByte())
                assertEquals(0x0B, body.readUnsignedByte())
                assertEquals(17, body.readUnsignedByte())
                assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
                return packetId
            }
            fun readRelease(packet: Pair<Int, ByteArray>): Int {
                assertEquals(0x62, packet.first)
                val body = DataInputStream(packet.second.inputStream())
                val packetId = body.readUnsignedShort()
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                assertEquals(0, body.available())
                return packetId
            }
            suspend fun publish(packetId: Int, payload: String, qos: Int): Int = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x30 or (qos shl 1), encode {
                    writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
                })
                if (qos == 1) publisher.readAcknowledgement(0x40, packetId)
                else {
                    publisher.readAcknowledgement(0x50, packetId)
                    publisher.writePacket(0x62, encode { writeShort(packetId) })
                    publisher.readAcknowledgement(0x70, packetId)
                }
                readDelivery(subscriber.readPacket(), payload, qos, duplicate = false)
            }

            val firstId = publish(81, "still-awaits-puback", qos = 1)
            val olderReleaseId = publish(82, "older-pubrel", qos = 2)
            val acknowledgedBeforeReplayId = publish(83, "acknowledged-before-replay", qos = 2)
            runInterruptible(Dispatchers.IO) {
                // The client's QoS2 receive order is C then B; acknowledge C first.
                subscriber.writePacket(0x50, encode { writeShort(olderReleaseId) })
                assertEquals(olderReleaseId, readRelease(subscriber.readPacket()))
            }
            val previousOwner = owner(clientId)
            disconnect(subscriber, previousOwner)

            val replayCommitted = CountDownLatch(1)
            val allowReplayResponse = CountDownLatch(1)
            val holdFirstReplay = AtomicBoolean(true)
            val connectionReady = CompletableDeferred<Unit>()
            val ready = ReplayConnectionReadyHandler(clientId, connectionReady)
            val registry = Application.handlerRegistry
            registry.register(MessageType.CONNECT, ready, HandlerPosition.LAST)
            doAnswer { invocation ->
                val result = invocation.callRealMethod()
                if (holdFirstReplay.compareAndSet(true, false)) {
                    replayCommitted.countDown()
                    check(allowReplayResponse.await(15, TimeUnit.SECONDS)) {
                        "The test must release replay after the previously received PUBLISH acknowledgement is queued"
                    }
                }
                result
            }.whenever(sessions).saveInflight(argThat {
                clientId == previousOwner.clientId && sessionId == previousOwner.sessionId && epoch > previousOwner.epoch
            }, eq(InflightDirection.OUTBOUND), argThat { messageId == firstId && retryCount > 0 })
            try {
                val replacement = runInterruptible(Dispatchers.IO) {
                    Socket("127.0.0.1", port).apply {
                        soTimeout = 5_000
                        peers.add(this)
                        getOutputStream().apply {
                            write(mqtt5ConnectPacket(clientId, byteArrayOf(0x11, 0, 0, 0, 60, 0x21, 0, 1)))
                            flush()
                        }
                        val connack = readPacket()
                        assertEquals(0x20, connack.first)
                        assertEquals(1, connack.second[0].toInt())
                        assertEquals(0, connack.second[1].toInt())
                    }
                }
                assertTrue(runInterruptible(Dispatchers.IO) { replayCommitted.await(5, TimeUnit.SECONDS) })
                runInterruptible(Dispatchers.IO) {
                    // B was received on the previous connection; its first PUBREC
                    // follows C's first PUBREC and need not wait for retransmission.
                    replacement.writePacket(0x50, encode { writeShort(acknowledgedBeforeReplayId) })
                    replacement.writePacket(0xC0, byteArrayOf())
                    val ping = replacement.readPacket()
                    assertEquals(0xD0, ping.first, "PING fences decoding of the preceding PUBREC while replay is blocked")
                    assertEquals(0, ping.second.size)
                }
                val runtime = requireNotNull(Application.clientManager.getClient(clientId))
                val queued = CompletableDeferred<Unit>()
                runtime.clientScope.launch { queued.complete(Unit) }
                withTimeout(5_000) { queued.await() }
                allowReplayResponse.countDown()
                withTimeout(5_000) { connectionReady.await() }
                runInterruptible(Dispatchers.IO) {
                    val releases = mutableListOf<Int>()
                    var publications = 0
                    // Only PUBREL has an ordering requirement here; the QoS1
                    // PUBLISH may appear anywhere relative to those two packets.
                    repeat(3) {
                        val packet = replacement.readPacket()
                        if (packet.first == 0x62) releases += readRelease(packet)
                        else {
                            assertEquals(firstId, readDelivery(packet, "still-awaits-puback", qos = 1, duplicate = true))
                            publications++
                        }
                    }
                    assertEquals(1, publications)
                    assertEquals(listOf(olderReleaseId, acknowledgedBeforeReplayId), releases,
                        "The prior connection's uncompleted PUBREL must precede the PUBREL from the new PUBREC")
                    replacement.writePacket(0xC0, byteArrayOf())
                    assertEquals(0xD0, replacement.readPacket().first,
                        "An already received QoS2 PUBLISH must not be retransmitted after its PUBREC commits")
                }
                val currentOwner = owner(clientId)
                assertEquals(previousOwner.sessionId, currentOwner.sessionId)
                assertEquals(InflightStatus.WAITING_FOR_PUBACK, runInterruptible(Dispatchers.IO) {
                    sessions.snapshot(currentOwner).outbound.single { it.messageId == firstId }.status
                })
                runInterruptible(Dispatchers.IO) {
                    replacement.writePacket(0x70, encode { writeShort(olderReleaseId) })
                    replacement.writePacket(0x70, encode { writeShort(acknowledgedBeforeReplayId) })
                    replacement.writePacket(0x40, encode { writeShort(firstId) })
                }
                withTimeout(5_000) {
                    while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() }) delay(10)
                }
            } finally {
                allowReplayResponse.countDown()
                registry.unregister(MessageType.CONNECT, ready)
            }
        }

    @ParameterizedTest
    @ValueSource(ints = [0, 128])
    fun `MQTT5 QoS2 send quota returns only at terminal acknowledgement`(reasonCode: Int) =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/receive-maximum/terminal"
            val subscriberId = "qos2-terminal-subscriber"
            val subscriber = connect(subscriberId, 5, receiveMaximum = 1).first
            subscribe(subscriber, topic, 5, qos = 2)
            val subscriberOwner = owner(subscriberId)
            val publisher = connect("qos2-terminal-publisher", 4).first
            val source = owner("qos2-terminal-publisher")
            val sessions = storage.ownedSessionStorage
            val secondProcessed = CompletableDeferred<DurablePublication>()
            val secondAttempts = CopyOnWriteArrayList<DurablePublication>()
            val completions = CopyOnWriteArrayList<DurablePublication>()
            fun recordSecondAttempt(publication: DurablePublication) {
                if (publication.publication.payload.decodeToString() == "second") {
                    secondAttempts += publication
                    secondProcessed.complete(publication)
                }
            }
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) {
                    val publication = invocation.getArgument<DurablePublication>(0)
                    completions += publication
                    recordSecondAttempt(publication)
                }
                result
            }.whenever(sessions).completePublication(any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) recordSecondAttempt(invocation.getArgument(0))
                result
            }.whenever(sessions).failPublication(any(), any(), any())

            suspend fun publish(packetId: Int, payload: String) = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x50, packetId)
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readAcknowledgement(0x70, packetId)
            }
            fun readDelivery(payload: String): Int {
                val delivery = subscriber.readPacket()
                assertEquals(0x34, delivery.first, "A new QoS2 delivery must use DUP=0 and cannot be a rejected exchange's PUBREL")
                val body = DataInputStream(delivery.second.inputStream())
                assertEquals(topic, body.readUTF())
                val packetId = body.readUnsignedShort()
                assertEquals(2, body.readUnsignedByte())
                assertEquals(0x0B, body.readUnsignedByte())
                assertEquals(17, body.readUnsignedByte())
                assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
                return packetId
            }
            fun readPubrel(packetId: Int) {
                val release = subscriber.readPacket()
                assertEquals(0x62, release.first)
                val body = DataInputStream(release.second.inputStream())
                assertEquals(packetId, body.readUnsignedShort())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                assertEquals(0, body.available())
            }
            fun pingWithoutDelivery() {
                subscriber.writePacket(0xC0, byteArrayOf())
                val response = subscriber.readPacket()
                assertEquals(0xD0, response.first,
                    "Receive Maximum=1 must preserve the live connection without releasing an unfinished QoS2 exchange's quota")
                assertEquals(0, response.second.size)
            }

            publish(41, "first")
            val firstPacketId = runInterruptible(Dispatchers.IO) { readDelivery("first") }
            publish(42, "second")
            withTimeout(5_000) { secondProcessed.await() }
            val receipts = runInterruptible(Dispatchers.IO) { sessions.snapshot(source).receipts }
            assertEquals(2, receipts.size)
            assertTrue(receipts.all { it.state == InboundQos2State.RELEASED })
            runInterruptible(Dispatchers.IO) {
                pingWithoutDelivery()
                subscriber.writePacket(0x50, encode {
                    writeShort(firstPacketId); writeByte(reasonCode); writeByte(0)
                })
            }
            if (reasonCode == 0) {
                runInterruptible(Dispatchers.IO) { readPubrel(firstPacketId) }
                val waiting = runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound }
                assertEquals(InflightStatus.WAITING_FOR_PUBCOMP,
                    waiting.single { it.messageId == firstPacketId }.status)
                // Observe a real retry after the PUBREC commit. A PING immediately
                // after PUBREL alone could precede an incorrectly unblocked retry.
                val lastAttempt = secondAttempts.maxOf { it.attempt }
                withTimeout(5_000) {
                    while (secondAttempts.none { it.attempt > lastAttempt }) delay(10)
                }
                runInterruptible(Dispatchers.IO) {
                    pingWithoutDelivery()
                    subscriber.writePacket(0x70, encode { writeShort(firstPacketId) })
                }
            }

            val secondPacketId = runInterruptible(Dispatchers.IO) { readDelivery("second") }
            val remaining = runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound }
            assertFalse(remaining.any { it.message.payload().toString(Charsets.UTF_8) == "first" },
                "PUBCOMP or a negative PUBREC must durably remove the first outbound exchange")
            assertEquals(secondPacketId, remaining.single().messageId)
            assertEquals(InflightStatus.WAITING_FOR_PUBREC, remaining.single().status)
            runInterruptible(Dispatchers.IO) {
                pingWithoutDelivery()
                subscriber.writePacket(0x50, encode { writeShort(secondPacketId) })
                readPubrel(secondPacketId)
                subscriber.writePacket(0x70, encode { writeShort(secondPacketId) })
            }
            withTimeout(5_000) {
                while (completions.size < 2 || !runInterruptible(Dispatchers.IO) {
                    sessions.snapshot(subscriberOwner).outbound.isEmpty()
                }) delay(10)
            }
            assertEquals(receipts.map { "qos2:${it.exchangeId}" }.toSet(),
                completions.map { it.publicationId }.toSet())
            assertEquals(2, completions.size, "Terminal acknowledgement must not duplicate either publication")
            runInterruptible(Dispatchers.IO) { pingWithoutDelivery() }
        }

    @Test
    fun `QoS2 PUBCOMP waits for durable release but does not wait for subscriber delivery`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/durable/acceptance"
            val payload = "accepted-before-subscriber-write"
            val packetId = 42
            val subscriberId = "qos2-durable-subscriber"
            val subscriber = connect(subscriberId, 4).first
            subscribe(subscriber, topic, 4)
            val publisher = connect("qos2-durable-publisher", 4).first
            val publisherOwner = owner("qos2-durable-publisher")
            val sessions = storage.ownedSessionStorage
            val releaseEntered = CountDownLatch(1)
            val allowRelease = CountDownLatch(1)
            val deliveryEntered = CountDownLatch(1)
            val allowDelivery = CountDownLatch(1)
            val firstDelivery = AtomicBoolean(true)
            val released = CompletableDeferred<ReleasedPublication>()
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                releaseEntered.countDown()
                check(allowRelease.await(15, TimeUnit.SECONDS)) { "The test did not release durable QoS2 acceptance" }
                val result = requireNotNull(invocation.callRealMethod() as ReleasedPublication?)
                released.complete(result)
                result
            }.whenever(sessions).releaseInboundQos2(any(), eq(packetId), anyOrNull())
            doAnswer { invocation ->
                if (firstDelivery.compareAndSet(true, false)) {
                    deliveryEntered.countDown()
                    check(allowDelivery.await(15, TimeUnit.SECONDS)) { "The test did not release subscriber delivery" }
                }
                invocation.callRealMethod()
            }.whenever(sessions).acceptPublicationDelivery(any(), argThat { clientId == subscriberId },
                anyOrNull(), anyOrNull())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())
            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic)
                        writeShort(packetId)
                        write(payload.toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, packetId)
                    publisher.writePacket(0x62, encode { writeShort(packetId) })
                    assertTrue(releaseEntered.await(5, TimeUnit.SECONDS),
                        "PUBREL must enter the durable release boundary before processing subscriber delivery")
                    publisher.soTimeout = 200
                    assertThrows(SocketTimeoutException::class.java, { publisher.readPacket() },
                        "PUBCOMP must wait for durable release to return successfully")
                    publisher.soTimeout = 5_000
                    allowRelease.countDown()
                    assertTrue(deliveryEntered.await(5, TimeUnit.SECONDS),
                        "The existing maintenance dispatcher must attempt the accepted publication")
                    publisher.readAcknowledgement(0x70, packetId)
                    assertFalse(completed.isCompleted,
                        "An accepted publication must remain unfinished while subscriber delivery is blocked")
                    subscriber.soTimeout = 200
                    assertThrows(SocketTimeoutException::class.java, { subscriber.readPacket() },
                        "The subscriber write must remain blocked after publisher completion")
                    subscriber.soTimeout = 5_000
                    allowDelivery.countDown()
                    val deliveredPacketId = readPublication(subscriber.readPacket(), topic, payload, 0x32)
                    subscriber.writePacket(0x40, encode { writeShort(deliveredPacketId) })
                }
                val accepted = withTimeout(5_000) { released.await() }
                val completion = withTimeout(5_000) { completed.await() }
                assertEquals(accepted.publicationId, completion.publicationId,
                    "The shared dispatcher must complete the exact publication accepted by PUBREL")
                val receipt = runInterruptible(Dispatchers.IO) {
                    sessions.getInboundQos2Receipt(publisherOwner, packetId)
                }
                assertEquals(accepted.exchangeId, receipt?.exchangeId)
                assertEquals(InboundQos2State.RELEASED, receipt?.state)
            } finally {
                allowRelease.countDown()
                allowDelivery.countDown()
            }
        }

    @Test
    fun `shared dispatcher promptly drains a committed QoS2 burst after its first delivery resumes`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/burst/drain"
            val count = 25
            val subscriberId = "qos2-burst-subscriber"
            val subscriber = connect(subscriberId, 4).first
            subscribe(subscriber, topic, 4)
            val publisher = connect("qos2-burst-publisher", 4).first
            val source = owner("qos2-burst-publisher")
            val sessions = storage.ownedSessionStorage
            val deliveryEntered = CountDownLatch(1)
            val allowDelivery = CountDownLatch(1)
            val firstDelivery = AtomicBoolean(true)
            val completions = CopyOnWriteArrayList<DurablePublication>()
            doAnswer { invocation ->
                if (firstDelivery.compareAndSet(true, false)) {
                    deliveryEntered.countDown()
                    check(allowDelivery.await(15, TimeUnit.SECONDS)) { "The test did not resume the held burst delivery" }
                }
                invocation.callRealMethod()
            }.whenever(sessions).acceptPublicationDelivery(any(), argThat { clientId == subscriberId },
                anyOrNull(), anyOrNull())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completions += invocation.getArgument<DurablePublication>(0)
                result
            }.whenever(sessions).completePublication(any(), any())
            doAnswer { invocation ->
                val batch = invocation.getArgument<List<DurablePublication>>(0)
                val results = (invocation.callRealMethod() as List<*>).map { it as Boolean }
                batch.zip(results).filter { it.second }.forEach { completions += it.first }
                results
            }.whenever(sessions).completePublicationBatch(any(), any())
            suspend fun publish(index: Int) = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(index); write("burst-$index".toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x50, index)
                publisher.writePacket(0x62, encode { writeShort(index) })
                publisher.readAcknowledgement(0x70, index)
            }
            try {
                publish(1)
                assertTrue(runInterruptible(Dispatchers.IO) { deliveryEntered.await(5, TimeUnit.SECONDS) },
                    "The shared dispatcher must reach the first subscriber delivery before queuing the rest")
                (2..count).forEach { publish(it) }
                val receipts = runInterruptible(Dispatchers.IO) { sessions.snapshot(source).receipts }
                assertEquals(count, receipts.size)
                assertTrue(receipts.all { it.state == InboundQos2State.RELEASED },
                    "All burst publications must be durably accepted before timing the drain")
                assertTrue(completions.isEmpty(), "The first delivery must remain blocked until the backlog is ready")
                val expectedIds = receipts.map { "qos2:${it.exchangeId}" }.toSet()
                val startedAt = System.nanoTime()
                val deadline = startedAt + TimeUnit.SECONDS.toNanos(3)
                allowDelivery.countDown()
                val payloads = runInterruptible(Dispatchers.IO) {
                    val received = linkedSetOf<String>()
                    try {
                        repeat(count) {
                            val remaining = deadline - System.nanoTime()
                            assertTrue(remaining > 0,
                                "The shared dispatcher drained only ${received.size}/$count publications within three seconds")
                            subscriber.soTimeout = TimeUnit.NANOSECONDS.toMillis(remaining).coerceAtLeast(1).toInt()
                            val packet = try {
                                subscriber.readPacket()
                            } catch (timeout: SocketTimeoutException) {
                                throw AssertionError(
                                    "The shared dispatcher drained only ${received.size}/$count publications within three seconds", timeout)
                            }
                            assertEquals(0x32, packet.first)
                            val body = DataInputStream(packet.second.inputStream())
                            assertEquals(topic, body.readUTF())
                            val packetId = body.readUnsignedShort()
                            val payload = String(body.readAllBytes(), Charsets.UTF_8)
                            assertTrue(received.add(payload), "Burst drain repeated payload $payload")
                            subscriber.writePacket(0x40, encode { writeShort(packetId) })
                        }
                        received
                    } finally {
                        subscriber.soTimeout = 5_000
                    }
                }
                assertEquals((1..count).map { "burst-$it" }.toSet(), payloads)
                val remainingMillis = TimeUnit.NANOSECONDS.toMillis(deadline - System.nanoTime())
                assertTrue(remainingMillis > 0, "The burst drain exceeded its three-second budget")
                withTimeout(remainingMillis) { while (completions.size < count) delay(5) }
                assertEquals(count, completions.size)
                assertEquals(expectedIds, completions.map { it.publicationId }.toSet(),
                    "The shared dispatcher must complete each exact accepted publication")
                assertTrue(completions.all { it.sourceOwner == source })
            } finally {
                allowDelivery.countDown()
            }
        }

    @Test
    fun `durable QoS2 retry preserves original tenant metadata and packet reuse accepts a fresh exchange`() =
        withBroker(spyOwnedStorage = true) {
            val registry = SimpleMeterRegistry()
            try {
                Application.metricsCollector = MetricsCollector(registry)
                val topic = "qos2/tenant/events"
                val subscriber = connect("tenant-subscriber", 4).first
                subscribe(subscriber, topic, 4)
                val publisher = connect("tenant-publisher", 4).first
                val source = owner("tenant-publisher")
                val sessions = storage.ownedSessionStorage
                val calls = CopyOnWriteArrayList<Triple<String, String, String>>()
                val completions = CopyOnWriteArrayList<DurablePublication>()
                val firstFailure = CompletableDeferred<DurablePublication>()
                val attempts = AtomicInteger()
                Application.handlerRegistry.registerPublishAdmission(TenantAdmission(), HandlerPosition.FIRST)
                Application.handlerRegistry.registerDurablePublishHandler(object : DurablePublishHandler {
                    override val id = "tenant-effects"
                    override val version = 1
                    override suspend fun handle(context: DurablePublishContext) {
                        calls += Triple(context.publicationId, context.publicationMetadata().getString("tenant"),
                            context.publication.payload.decodeToString())
                        if (attempts.incrementAndGet() == 1) {
                            context.publicationMetadata().put("tenant", "failed-handler-mutation")
                            context.publication.payload[0] = 0
                            error("First durable effect refused acceptance")
                        }
                    }
                })
                doAnswer { invocation ->
                    val result = invocation.callRealMethod() as Boolean
                    if (result) firstFailure.complete(invocation.getArgument(0))
                    result
                }.whenever(sessions).failPublication(any(), any(), any())
                doAnswer { invocation ->
                    val result = invocation.callRealMethod() as Boolean
                    if (result) completions += invocation.getArgument<DurablePublication>(0)
                    result
                }.whenever(sessions).completePublication(any(), any())

                suspend fun publish(payload: String, duplicate: Boolean = false) = runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(if (duplicate) 0x3C else 0x34, encode {
                        writeUTF(topic); writeShort(42); write(payload.toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, 42)
                }
                suspend fun release() = runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x62, encode { writeShort(42) })
                    publisher.readAcknowledgement(0x70, 42)
                }
                suspend fun receive(payload: String) = runInterruptible(Dispatchers.IO) {
                    val packetId = readPublication(subscriber.readPacket(), topic, payload, 0x32)
                    subscriber.writePacket(0x40, encode { writeShort(packetId) })
                }

                publish("tenant-a")
                publish("replacement-tenant", duplicate = true)
                val first = runInterruptible(Dispatchers.IO) { requireNotNull(sessions.getInboundQos2Receipt(source, 42)) }
                assertEquals("tenant-a", first.extensions?.metadata()?.getString("tenant"))
                release()
                val failed = withTimeout(5_000) { firstFailure.await() }
                assertEquals("qos2:${first.exchangeId}", failed.publicationId)
                assertEquals(0.0, registry.get("mqtt.messages.published").counter().count(),
                    "A failed durable attempt must not count as a completed publication")
                receive("tenant-a")
                withTimeout(5_000) { while (completions.size < 1) delay(10) }
                assertEquals(listOf(
                    Triple(failed.publicationId, "tenant-a", "tenant-a"),
                    Triple(failed.publicationId, "tenant-a", "tenant-a")
                ), calls.toList(), "A failed attempt must not change the frozen metadata or publication")

                publish("tenant-b")
                val second = runInterruptible(Dispatchers.IO) { requireNotNull(sessions.getInboundQos2Receipt(source, 42)) }
                assertNotEquals(first.exchangeId, second.exchangeId)
                release()
                receive("tenant-b")
                withTimeout(5_000) { while (completions.size < 2) delay(10) }
                assertEquals(Triple("qos2:${second.exchangeId}", "tenant-b", "tenant-b"), calls.last())
                assertEquals(setOf("qos2:${first.exchangeId}", "qos2:${second.exchangeId}"),
                    completions.map { it.publicationId }.toSet())
                assertEquals(3, calls.size)
                withTimeout(5_000) {
                    while (registry.get("mqtt.messages.published").counter().count() < 2.0) delay(10)
                }
                release()
                subscribe(publisher, "qos2/metric/barrier", 4)
                assertEquals(2.0, registry.get("mqtt.messages.published").counter().count(),
                    "Retries and duplicate PUBREL must count each completed publication once")
            } finally {
                registry.close()
            }
        }

    private class TenantAdmission : StepHandler<io.vertx.mqtt.messages.MqttPublishMessage>() {
        override suspend fun handle(context: ChainContext<io.vertx.mqtt.messages.MqttPublishMessage>, next: suspend () -> Unit) {
            context.setPublicationMetadata(JsonObject().put("tenant", context.message.payload().toString()))
            next()
        }
    }

    @Test
    fun `retained QoS2 refusal retries after PUBCOMP and completes the same accepted publication`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/retained/retry"
            val subscriber = connect("qos2-retained-subscriber", 4).first
            subscribe(subscriber, topic, 4)
            val publisher = connect("qos2-retained-publisher", 4).first
            val source = owner("qos2-retained-publisher")
            val sessions = storage.ownedSessionStorage
            val firstMutation = AtomicBoolean(true)
            val failed = CompletableDeferred<DurablePublication>()
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                if (firstMutation.compareAndSet(true, false)) error("Retained storage refused acceptance")
                invocation.callRealMethod()
            }.whenever(sessions).applyRetainedPublication(
                argThat { sourceOwner == source && publication.topicName == topic })
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) failed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).failPublication(any(), any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())

            runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x35, encode { writeUTF(topic); writeShort(42); write("retained-original".toByteArray()) })
                publisher.readAcknowledgement(0x50, 42)
                publisher.writePacket(0x62, encode { writeShort(42) })
                publisher.readAcknowledgement(0x70, 42)
            }
            val rejected = withTimeout(5_000) { failed.await() }
            val receipt = runInterruptible(Dispatchers.IO) { requireNotNull(sessions.getInboundQos2Receipt(source, 42)) }
            assertEquals(InboundQos2State.RELEASED, receipt.state)
            assertEquals("qos2:${receipt.exchangeId}", rejected.publicationId)
            runInterruptible(Dispatchers.IO) {
                val packetId = readPublication(subscriber.readPacket(), topic, "retained-original", 0x32)
                subscriber.writePacket(0x40, encode { writeShort(packetId) })
            }
            val accepted = withTimeout(5_000) { completed.await() }
            assertEquals(rejected.publicationId, accepted.publicationId)
            assertTrue(accepted.attempt > rejected.attempt)
        }

    @Test
    fun `local fanout refusal retries the accepted publication after PUBCOMP`() =
        withBroker(spyOwnedStorage = true, spyClientManager = true) {
            val topic = "qos2/fanout/refusal"
            val subscriberId = "qos2-fanout-subscriber"
            val publisherId = "qos2-fanout-publisher"
            val subscriber = connect(subscriberId, 4).first
            subscribe(subscriber, topic, 4)
            val publisher = connect(publisherId, 4).first
            val source = owner(publisherId)
            val sessions = storage.ownedSessionStorage
            val manager = Application.clientManager
            val refused = AtomicBoolean(true)
            val failed = CompletableDeferred<DurablePublication>()
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                if (refused.compareAndSet(true, false)) {
                    error("Local fanout refused the accepted publication")
                }
                invocation.callRealMethod()
            }.whenever(manager).acceptPublicationLocally(any(),
                argThat { sourceOwner.clientId == publisherId && publication.topicName == topic }, any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) failed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).failPublication(any(), any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())

            runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(42); write("fanout-refusal".toByteArray())
                })
                publisher.readAcknowledgement(0x50, 42)
                publisher.writePacket(0x62, encode { writeShort(42) })
                publisher.readAcknowledgement(0x70, 42)
            }
            val rejectedAttempt = withTimeout(5_000) { failed.await() }
            val receipt = requireNotNull(sessions.getInboundQos2Receipt(source, 42))
            assertEquals(InboundQos2State.RELEASED, receipt.state)
            assertEquals("qos2:${receipt.exchangeId}", rejectedAttempt.publicationId)
            val packetId = runInterruptible(Dispatchers.IO) {
                readPublication(subscriber.readPacket(), topic, "fanout-refusal", 0x32)
            }
            runInterruptible(Dispatchers.IO) { subscriber.writePacket(0x40, encode { writeShort(packetId) }) }
            val completedAttempt = withTimeout(5_000) { completed.await() }
            assertEquals(rejectedAttempt.publicationId, completedAttempt.publicationId)
            assertTrue(completedAttempt.attempt > rejectedAttempt.attempt)
        }

    @ParameterizedTest(name = "deleteReplacement={0}")
    @ValueSource(booleans = [false, true])
    fun `retained QoS2 retry preserves a later ordinary retained mutation`(deleteReplacement: Boolean) =
        withBroker(spyOwnedStorage = true, spyClientManager = true) {
            val topic = "qos2/retained/retry/$deleteReplacement/value"
            val filter = "qos2/retained/retry/$deleteReplacement/+"
            val publisherId = "retained-retry-original-$deleteReplacement"
            val publisher = connect(publisherId, 4).first
            val replacement = connect("retained-retry-replacement-$deleteReplacement", 4).first
            val source = owner(publisherId)
            val sessions = storage.ownedSessionStorage
            val manager = Application.clientManager
            val originalPayload = "retained-original-A"
            val replacementPayload = "retained-newer-B"
            val firstFanout = AtomicBoolean(true)
            val failureEntered = CompletableDeferred<DurablePublication>()
            val failureCommitted = CompletableDeferred<DurablePublication>()
            val completed = CompletableDeferred<DurablePublication>()
            val allowFailure = CountDownLatch(1)
            doAnswer { invocation ->
                if (firstFanout.compareAndSet(true, false)) error("Local fanout failed after retained acceptance")
                invocation.callRealMethod()
            }.whenever(manager).acceptPublicationLocally(any(),
                argThat { sourceOwner.clientId == publisherId && publication.topicName == topic }, any(), any())
            doAnswer { invocation ->
                val publication = invocation.getArgument<DurablePublication>(0)
                failureEntered.complete(publication)
                check(allowFailure.await(15, TimeUnit.SECONDS)) {
                    "The test must release the real retry commit after the replacement PUBACK"
                }
                val result = invocation.callRealMethod() as Boolean
                if (result) failureCommitted.complete(publication)
                result
            }.whenever(sessions).failPublication(
                argThat { sourceOwner.clientId == publisherId && publication.topicName == topic }, any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(
                argThat { sourceOwner.clientId == publisherId && publication.topicName == topic }, any())

            suspend fun retainedState() = runInterruptible(Dispatchers.IO) {
                val retained = storage.retainedMessageStorage
                retained.getRetainedMessage(topic)?.message?.payload()?.toString(Charsets.UTF_8) to
                    retained.collectRetainedPages(filter).mapValues { (_, value) ->
                        value.message.payload().toString(Charsets.UTF_8)
                    }
            }

            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x35, encode {
                        writeUTF(topic); writeShort(42); write(originalPayload.toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, 42)
                    publisher.writePacket(0x62, encode { writeShort(42) })
                    publisher.readAcknowledgement(0x70, 42)
                }
                val rejectedAttempt = withTimeout(5_000) { failureEntered.await() }
                val receipt = runInterruptible(Dispatchers.IO) {
                    requireNotNull(sessions.getInboundQos2Receipt(source, 42))
                }
                assertEquals(InboundQos2State.RELEASED, receipt.state)
                assertEquals("qos2:${receipt.exchangeId}", rejectedAttempt.publicationId)
                assertEquals(originalPayload to mapOf(topic to originalPayload), retainedState(),
                    "A must be genuinely retained before its downstream failure reaches the retry gate")
                assertFalse(failureCommitted.isCompleted, "The retry must not commit before B is acknowledged")
                assertFalse(completed.isCompleted, "A must remain unfinished while its failure commit is gated")

                runInterruptible(Dispatchers.IO) {
                    replacement.writePacket(0x33, encode {
                        writeUTF(topic); writeShort(43)
                        if (!deleteReplacement) write(replacementPayload.toByteArray(Charsets.UTF_8))
                    })
                    replacement.readAcknowledgement(0x40, 43)
                }
                val expected = if (deleteReplacement) null to emptyMap<String, String>()
                    else replacementPayload to mapOf(topic to replacementPayload)
                assertEquals(expected, retainedState(),
                    "B's ordinary QoS1 PUBACK must follow its real retained write or deletion")
                assertFalse(failureCommitted.isCompleted, "B must commit before A can be scheduled for retry")

                allowFailure.countDown()
                val failed = withTimeout(5_000) { failureCommitted.await() }
                assertEquals(rejectedAttempt, failed, "The real failure commit must schedule the gated attempt")
                val accepted = withTimeout(5_000) { completed.await() }
                assertEquals(failed.publicationId, accepted.publicationId)
                assertTrue(accepted.attempt > failed.attempt, "Completion must come from a reclaimed attempt")
                assertNotEquals(failed.claimId, accepted.claimId)
                assertEquals(expected, retainedState(),
                    "Retrying A after retained acceptance must preserve B in exact and wildcard queries")
            } finally {
                allowFailure.countDown()
            }
        }

    @Test
    fun `partial fanout retries only the subscriber that has not durably accepted the publication`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/fanout/partial"
            val payload = "partially-accepted-publication"
            val acceptedSubscriberId = "qos2-partial-accepted"
            val rejectedSubscriberId = "qos2-partial-rejected"
            val publisherId = "qos2-partial-publisher"
            val acceptedSubscriber = connect(acceptedSubscriberId, 4).first
            subscribe(acceptedSubscriber, topic, 4)
            val acceptedOwner = owner(acceptedSubscriberId)
            val rejectedSubscriber = connect(rejectedSubscriberId, 4).first
            subscribe(rejectedSubscriber, topic, 4)
            val rejectedOwner = owner(rejectedSubscriberId)
            val publisher = connect(publisherId, 4).first
            val sessions = storage.ownedSessionStorage
            val rejectedWriteEntered = CountDownLatch(1)
            val firstSubscriberAcknowledged = CountDownLatch(1)
            val allowRetry = CountDownLatch(1)
            val rejectFirstWrite = AtomicBoolean(true)
            val holdFirstFailure = AtomicBoolean(true)
            val failed = CompletableDeferred<DurablePublication>()
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                if (rejectFirstWrite.compareAndSet(true, false)) {
                    rejectedWriteEntered.countDown()
                    check(firstSubscriberAcknowledged.await(15, TimeUnit.SECONDS)) {
                        "The first subscriber must commit PUBACK before rejecting the other target"
                    }
                    error("The second subscriber refused durable acceptance before its storage commit")
                }
                invocation.callRealMethod()
            }.whenever(sessions).acceptPublicationDelivery(any(), argThat { clientId == rejectedSubscriberId },
                anyOrNull(), anyOrNull())
            doAnswer { invocation ->
                if (holdFirstFailure.compareAndSet(true, false)) {
                    failed.complete(invocation.getArgument(0))
                    check(allowRetry.await(15, TimeUnit.SECONDS)) {
                        "The rejected subscriber must reconnect before the publication retries"
                    }
                }
                invocation.callRealMethod()
            }.whenever(sessions).failPublication(any(), any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())

            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic); writeShort(42); write(payload.toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, 42)
                    publisher.writePacket(0x62, encode { writeShort(42) })
                    publisher.readAcknowledgement(0x70, 42)
                    assertTrue(rejectedWriteEntered.await(5, TimeUnit.SECONDS),
                        "The second target must enter durable acceptance before failing")
                    val packetId = readPublication(acceptedSubscriber.readPacket(), topic, payload, 0x32)
                    acceptedSubscriber.writePacket(0x40, encode { writeShort(packetId) })
                }
                withTimeout(5_000) {
                    while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(acceptedOwner).outbound.isEmpty() }) delay(10)
                }
                firstSubscriberAcknowledged.countDown()
                val rejectedAttempt = withTimeout(5_000) { failed.await() }

                // Exercise a new connection of the same target session whether the broker
                // closes a failed write itself or retains the connection for a later retry.
                runInterruptible(Dispatchers.IO) { rejectedSubscriber.close() }
                awaitDisconnection(rejectedOwner)
                val replacement = connect(rejectedSubscriberId, 4)
                assertTrue(replacement.second)
                val replacementOwner = owner(rejectedSubscriberId)
                assertEquals(rejectedOwner.sessionId, replacementOwner.sessionId)
                assertNotEquals(rejectedOwner.connectionId, replacementOwner.connectionId)
                allowRetry.countDown()

                val completedAttempt = withTimeout(5_000) { completed.await() }
                assertEquals(rejectedAttempt.publicationId, completedAttempt.publicationId)
                assertTrue(completedAttempt.attempt > rejectedAttempt.attempt)
                runInterruptible(Dispatchers.IO) {
                    acceptedSubscriber.writePacket(0xC0, byteArrayOf())
                    val response = acceptedSubscriber.readPacket()
                    assertEquals(0xD0, response.first,
                        "A target whose delivery and PUBACK committed must not receive a new PUBLISH on fanout retry")
                    assertEquals(0, response.second.size)
                    val packetId = readPublication(replacement.first.readPacket(), topic, payload, 0x32)
                    replacement.first.writePacket(0x40, encode { writeShort(packetId) })
                }
                withTimeout(5_000) {
                    while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(replacementOwner).outbound.isEmpty() }) delay(10)
                }
                runInterruptible(Dispatchers.IO) {
                    replacement.first.writePacket(0xC0, byteArrayOf())
                    val response = replacement.first.readPacket()
                    assertEquals(0xD0, response.first,
                        "A failed reservation must not be restored alongside the accepted retry")
                    assertEquals(0, response.second.size)
                }
            } finally {
                firstSubscriberAcknowledged.countDown()
                allowRetry.countDown()
            }
        }

    @Test
    fun `one refused target does not starve subscribers beyond the first delivery batch`() =
        withBroker(spyOwnedStorage = true, maxBlockingQueued = 64) {
            val topic = "qos2/fanout/batch-progress"
            val payload = "deliver-to-every-available-target"
            val subscribers = linkedMapOf<String, Socket>()
            val subscriberOwners = linkedMapOf<String, SessionOwner>()
            repeat(33) { index ->
                val clientId = "qos2-batch-progress-subscriber-$index"
                val subscriber = connect(clientId, 4).first
                subscribe(subscriber, topic, 4)
                subscribers[clientId] = subscriber
                subscriberOwners[clientId] = owner(clientId)
            }
            val publisherId = "qos2-batch-progress-publisher"
            val publisher = connect(publisherId, 4).first
            val publisherOwner = owner(publisherId)
            val sessions = storage.ownedSessionStorage
            val planPrepared = CompletableDeferred<List<PublicationDeliveryTarget>>()
            val rejectedClientId = AtomicReference<String?>(null)
            val captureFirstPlan = AtomicBoolean(true)
            val rejectFirstAcceptance = AtomicBoolean(true)
            val holdFirstFailure = AtomicBoolean(true)
            val allowRetry = CountDownLatch(1)
            val failed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                @Suppress("UNCHECKED_CAST")
                val pending = invocation.callRealMethod() as List<PublicationDeliveryTarget>?
                if (captureFirstPlan.compareAndSet(true, false)) {
                    val plan = requireNotNull(pending).toList()
                    assertEquals(33, plan.size)
                    rejectedClientId.set(plan.first().clientId)
                    planPrepared.complete(plan)
                }
                pending
            }.whenever(sessions).preparePublicationDeliveries(any(), any(), any())
            doAnswer { invocation ->
                val target = invocation.getArgument<PublicationDeliveryTarget>(1)
                if (target.clientId == rejectedClientId.get() && rejectFirstAcceptance.compareAndSet(true, false)) {
                    error("The first frozen target refused acceptance before its storage commit")
                }
                invocation.callRealMethod()
            }.whenever(sessions).acceptPublicationDelivery(any(), any(), anyOrNull(), anyOrNull())
            doAnswer { invocation ->
                if (holdFirstFailure.compareAndSet(true, false)) {
                    failed.complete(invocation.getArgument(0))
                    check(allowRetry.await(15, TimeUnit.SECONDS)) {
                        "The other delivery batches must finish before the refused publication retries"
                    }
                }
                invocation.callRealMethod()
            }.whenever(sessions).failPublication(any(), any(), any())
            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic); writeShort(42); write(payload.toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, 42)
                    publisher.writePacket(0x62, encode { writeShort(42) })
                    publisher.readAcknowledgement(0x70, 42)
                }
                val plan = withTimeout(5_000) { planPrepared.await() }
                val failedAttempt = withTimeout(5_000) { failed.await() }
                val receipt = runInterruptible(Dispatchers.IO) {
                    requireNotNull(sessions.getInboundQos2Receipt(publisherOwner, 42))
                }
                assertEquals("qos2:${receipt.exchangeId}", failedAttempt.publicationId)
                assertEquals(subscribers.keys, plan.map { it.clientId }.toSet())
                // Read the final planned target first: its absence must expose a stopped
                // later batch independently of the subscription tree's iteration order.
                val deliveryOrder = listOf(plan.last().clientId) + plan.drop(1).dropLast(1).map { it.clientId }
                assertEquals(32, deliveryOrder.size)
                assertFalse(deliveryOrder.contains(plan.first().clientId))
                runInterruptible(Dispatchers.IO) {
                    deliveryOrder.forEach { clientId ->
                        val subscriber = subscribers.getValue(clientId)
                        val delivery = try {
                            subscriber.readPacket()
                        } catch (timeout: SocketTimeoutException) {
                            throw AssertionError("Available target $clientId must receive its publication before a whole-work retry", timeout)
                        }
                        val packetId = readPublication(delivery, topic, payload, 0x32)
                        subscriber.writePacket(0x40, encode { writeShort(packetId) })
                    }
                }
                withTimeout(5_000) {
                    while (deliveryOrder.any { clientId ->
                        !runInterruptible(Dispatchers.IO) {
                            sessions.snapshot(subscriberOwners.getValue(clientId)).outbound.isEmpty()
                        }
                    }) delay(10)
                }
                assertEquals(1L, allowRetry.count,
                    "All other targets must receive and commit PUBACK before any whole-publication retry")
            } finally {
                allowRetry.countDown()
            }
        }

    @Test
    fun `bounded storage queue saturation during durable target acceptance retries without closing healthy subscriber`() =
        withBroker(spyOwnedStorage = true, maxBlockingConcurrent = 1, maxBlockingQueued = 1) {
            val topic = "qos2/fanout/storage-capacity"
            val payload = "retry-target-after-storage-capacity-returns"
            val subscribers = linkedMapOf<String, Socket>()
            val subscriberOwners = linkedMapOf<String, SessionOwner>()
            repeat(3) { index ->
                val clientId = "qos2-storage-capacity-subscriber-$index"
                val subscriber = connect(clientId, 4).first
                subscribe(subscriber, topic, 4)
                subscribers[clientId] = subscriber
                subscriberOwners[clientId] = owner(clientId)
            }
            val publisher = connect("qos2-storage-capacity-publisher", 4).first
            val sessions = storage.ownedSessionStorage
            val planPrepared = CompletableDeferred<List<PublicationDeliveryTarget>>()
            val firstClientId = AtomicReference<String?>(null)
            val captureFirstPlan = AtomicBoolean(true)
            val holdFirstAcceptance = AtomicBoolean(true)
            val firstAcceptanceEntered = CountDownLatch(1)
            val allowFirstAcceptance = CountDownLatch(1)
            val physicalAcceptances = AtomicInteger()
            val holdFirstFailure = AtomicBoolean(true)
            val allowRetry = CountDownLatch(1)
            val failed = CompletableDeferred<DurablePublication>()
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                @Suppress("UNCHECKED_CAST")
                val pending = invocation.callRealMethod() as List<PublicationDeliveryTarget>?
                if (captureFirstPlan.compareAndSet(true, false)) {
                    val plan = requireNotNull(pending).toList()
                    assertEquals(3, plan.size)
                    firstClientId.set(plan.first().clientId)
                    planPrepared.complete(plan)
                }
                pending
            }.whenever(sessions).preparePublicationDeliveries(any(), any(), any())
            doAnswer { invocation ->
                val target = invocation.getArgument<PublicationDeliveryTarget>(1)
                physicalAcceptances.incrementAndGet()
                if (target.clientId == firstClientId.get() && holdFirstAcceptance.compareAndSet(true, false)) {
                    firstAcceptanceEntered.countDown()
                    check(allowFirstAcceptance.await(15, TimeUnit.SECONDS)) {
                        "The test must release the single occupied worker after the last target hits capacity"
                    }
                }
                invocation.callRealMethod()
            }.whenever(sessions).acceptPublicationDelivery(any(), any(), anyOrNull(), anyOrNull())
            doAnswer { invocation ->
                if (holdFirstFailure.compareAndSet(true, false)) {
                    failed.complete(invocation.getArgument(0))
                    check(allowRetry.await(15, TimeUnit.SECONDS)) {
                        "The saturated target must remain connected before the whole publication retries"
                    }
                }
                invocation.callRealMethod()
            }.whenever(sessions).failPublication(any(), any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())
            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic); writeShort(42); write(payload.toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, 42)
                    publisher.writePacket(0x62, encode { writeShort(42) })
                    publisher.readAcknowledgement(0x70, 42)
                    assertTrue(firstAcceptanceEntered.await(5, TimeUnit.SECONDS))
                }
                val plan = withTimeout(5_000) { planPrepared.await() }
                // The first target occupies the worker and the second fills its sole
                // queue slot, so the third target encounters actual admission refusal.
                delay(100)
                allowFirstAcceptance.countDown()
                val failedAttempt = withTimeout(5_000) { failed.await() }
                assertEquals(2, physicalAcceptances.get(),
                    "Capacity must reject the last target before entering its physical storage operation")
                val pendingSubscriber = subscribers.getValue(plan.last().clientId)
                val packetIds = linkedMapOf<String, Int>()
                runInterruptible(Dispatchers.IO) {
                    plan.dropLast(1).forEach { target ->
                        packetIds[target.clientId] = readPublication(subscribers.getValue(target.clientId).readPacket(), topic, payload, 0x32)
                    }
                    pendingSubscriber.writePacket(0xC0, byteArrayOf())
                    val response = pendingSubscriber.readPacket()
                    assertEquals(0xD0, response.first,
                        "Temporary storage capacity rejection must preserve the healthy subscriber transport")
                    assertEquals(0, response.second.size)
                }
                assertTrue(runInterruptible(Dispatchers.IO) {
                    sessions.snapshot(subscriberOwners.getValue(plan.last().clientId)).outbound.isEmpty()
                }, "A capacity rejection must not manufacture a durable outbound record")

                allowRetry.countDown()
                val completedAttempt = withTimeout(5_000) { completed.await() }
                assertEquals(failedAttempt.publicationId, completedAttempt.publicationId)
                assertTrue(completedAttempt.attempt > failedAttempt.attempt)
                packetIds[plan.last().clientId] = runInterruptible(Dispatchers.IO) {
                    readPublication(pendingSubscriber.readPacket(), topic, payload, 0x32)
                }
                // The completion callback runs inside the physical worker. Let its
                // successful response return before starting the sequential ACKs.
                delay(10)
                for (target in plan) {
                    val packetId = packetIds.getValue(target.clientId)
                    val subscriber = subscribers.getValue(target.clientId)
                    runInterruptible(Dispatchers.IO) { subscriber.writePacket(0x40, encode { writeShort(packetId) }) }
                    withTimeout(5_000) {
                        while (!runInterruptible(Dispatchers.IO) {
                            sessions.snapshot(subscriberOwners.getValue(target.clientId)).outbound.isEmpty()
                        }) delay(10)
                    }
                    runInterruptible(Dispatchers.IO) {
                        subscriber.writePacket(0xC0, byteArrayOf())
                        assertEquals(0xD0, subscriber.readPacket().first,
                            "Each target must remain usable and receive its publication exactly once")
                    }
                }
            } finally {
                allowFirstAcceptance.countDown()
                allowRetry.countDown()
            }
        }

    @Test
    fun `acceptance commit followed by an exception restores the same delivery without a second fanout`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/fanout/committed-exception"
            val payload = "accepted-before-call-failed"
            val subscriberId = "qos2-committed-exception-subscriber"
            val publisherId = "qos2-committed-exception-publisher"
            val subscriber = connect(subscriberId, 4).first
            subscribe(subscriber, topic, 4)
            val previousOwner = owner(subscriberId)
            val publisher = connect(publisherId, 4).first
            val sessions = storage.ownedSessionStorage
            val committedDelivery = CompletableDeferred<InflightMessage>()
            val failAfterCommit = AtomicBoolean(true)
            val holdFirstFailure = AtomicBoolean(true)
            val allowRetry = CountDownLatch(1)
            val failed = CompletableDeferred<DurablePublication>()
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as PublicationDeliveryResult
                if (failAfterCommit.compareAndSet(true, false)) {
                    assertEquals(PublicationDeliveryResult.ACCEPTED, result)
                    committedDelivery.complete(requireNotNull(invocation.getArgument<InflightMessage?>(3)))
                    error("The acceptance call failed after committing the target and outbound delivery")
                }
                result
            }.whenever(sessions).acceptPublicationDelivery(any(), argThat { clientId == subscriberId },
                anyOrNull(), anyOrNull())
            doAnswer { invocation ->
                if (holdFirstFailure.compareAndSet(true, false)) {
                    failed.complete(invocation.getArgument(0))
                    check(allowRetry.await(15, TimeUnit.SECONDS)) {
                        "The committed delivery must reconnect and commit PUBACK before the publication retries"
                    }
                }
                invocation.callRealMethod()
            }.whenever(sessions).failPublication(any(), any(), any())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())

            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic); writeShort(42); write(payload.toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, 42)
                    publisher.writePacket(0x62, encode { writeShort(42) })
                    publisher.readAcknowledgement(0x70, 42)
                }
                val accepted = withTimeout(5_000) { committedDelivery.await() }
                val failedAttempt = withTimeout(5_000) { failed.await() }
                runInterruptible(Dispatchers.IO) { subscriber.close() }
                awaitDisconnection(previousOwner)
                val replacement = connect(subscriberId, 4)
                assertTrue(replacement.second)
                val replacementOwner = owner(subscriberId)
                assertEquals(previousOwner.sessionId, replacementOwner.sessionId)
                assertNotEquals(previousOwner.connectionId, replacementOwner.connectionId)
                val restored = runInterruptible(Dispatchers.IO) { sessions.snapshot(replacementOwner).outbound }
                assertEquals(listOf(accepted.messageId), restored.map { it.messageId },
                    "A failed acceptance result must not erase or replace the outbound record it already committed")
                runInterruptible(Dispatchers.IO) {
                    val restoredPacketId = readPublication(replacement.first.readPacket(), topic, payload, 0x3A)
                    assertEquals(accepted.messageId, restoredPacketId,
                        "The restored DUP delivery must retain the originally committed packet identifier")
                    replacement.first.writePacket(0x40, encode { writeShort(restoredPacketId) })
                }
                withTimeout(5_000) {
                    while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(replacementOwner).outbound.isEmpty() }) delay(10)
                }
                allowRetry.countDown()
                val completedAttempt = withTimeout(5_000) { completed.await() }
                assertEquals(failedAttempt.publicationId, completedAttempt.publicationId)
                assertTrue(completedAttempt.attempt > failedAttempt.attempt)
                runInterruptible(Dispatchers.IO) {
                    replacement.first.writePacket(0xC0, byteArrayOf())
                    val response = replacement.first.readPacket()
                    assertEquals(0xD0, response.first,
                        "An acknowledged delivery must remain accepted when the publication resumes after a failed call result")
                    assertEquals(0, response.second.size)
                }
                assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(replacementOwner).outbound.isEmpty() })
            } finally {
                allowRetry.countDown()
            }
        }

    @Test
    fun `completion failure retries the work without redelivering an acknowledged target`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/completion/retry"
            val subscriberId = "qos2-completion-subscriber"
            val publisherId = "qos2-completion-publisher"
            val subscriber = connect(subscriberId, 4).first
            subscribe(subscriber, topic, 4)
            val subscriberOwner = owner(subscriberId)
            val publisher = connect(publisherId, 4).first
            val sessions = storage.ownedSessionStorage
            val firstSubscriberAcknowledged = CountDownLatch(1)
            val firstCompletionFailure = CompletableDeferred<DurablePublication>()
            val completionCalls = CopyOnWriteArrayList<DurablePublication>()
            val completed = CompletableDeferred<DurablePublication>()
            val failCompletion = AtomicBoolean(true)
            doAnswer { invocation ->
                val publication = invocation.getArgument<DurablePublication>(0)
                completionCalls += publication
                if (failCompletion.compareAndSet(true, false)) {
                    check(firstSubscriberAcknowledged.await(15, TimeUnit.SECONDS)) {
                        "The subscriber must commit PUBACK before the first completion fails"
                    }
                    firstCompletionFailure.complete(publication)
                    error("Completion commit failed before acknowledging the publication")
                }
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(publication)
                result
            }.whenever(sessions).completePublication(any(), any())

            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic); writeShort(42); write("completion-retry".toByteArray())
                    })
                    publisher.readAcknowledgement(0x50, 42)
                    publisher.writePacket(0x62, encode { writeShort(42) })
                    publisher.readAcknowledgement(0x70, 42)
                    val packetId = readPublication(subscriber.readPacket(), topic, "completion-retry", 0x32)
                    subscriber.writePacket(0x40, encode { writeShort(packetId) })
                }
                withTimeout(5_000) {
                    while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound.isEmpty() }) delay(10)
                }
                firstSubscriberAcknowledged.countDown()
                val firstAttempt = withTimeout(5_000) { firstCompletionFailure.await() }
                val completedAttempt = withTimeout(5_000) { completed.await() }
                assertTrue(completionCalls.size >= 2, "A failed completion must cause a later completion attempt")
                assertTrue(completionCalls.all { it.publicationId == firstAttempt.publicationId })
                assertEquals(firstAttempt.publicationId, completedAttempt.publicationId)
                assertTrue(completedAttempt.attempt > firstAttempt.attempt)
                assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(subscriberOwner).outbound.isEmpty() })
                runInterruptible(Dispatchers.IO) {
                    subscriber.writePacket(0xC0, byteArrayOf())
                    val response = subscriber.readPacket()
                    assertEquals(0xD0, response.first,
                        "Retrying completion must not redeliver an already acknowledged target")
                    assertEquals(0, response.second.size)
                }
            } finally {
                firstSubscriberAcknowledged.countDown()
            }
        }

    @Test
    fun `expiry during an accepted delivery response prevents first send and reconnect replay`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/expiry/accepted-response"
            val subscriberId = "qos2-expiry-response-subscriber"
            val publisherId = "qos2-expiry-response-publisher"
            val subscriber = connect(subscriberId, 4).first
            subscribe(subscriber, topic, 4)
            val subscriberOwner = owner(subscriberId)
            val publisher = connect(publisherId, 5).first
            val publisherOwner = owner(publisherId)
            val sessions = storage.ownedSessionStorage
            val deliveryCommitted = CountDownLatch(1)
            val allowAcceptanceResponse = CountDownLatch(1)
            val holdFirstAcceptance = AtomicBoolean(true)
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as PublicationDeliveryResult
                if (holdFirstAcceptance.compareAndSet(true, false)) {
                    assertEquals(PublicationDeliveryResult.ACCEPTED, result)
                    deliveryCommitted.countDown()
                    check(allowAcceptanceResponse.await(30, TimeUnit.SECONDS)) {
                        "The test must release the acceptance response after the original publication deadline"
                    }
                }
                result
            }.whenever(sessions).acceptPublicationDelivery(any(), argThat { clientId == subscriberId },
                anyOrNull(), anyOrNull())
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())
            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic); writeShort(42)
                        writeByte(5); writeByte(0x02); writeInt(10)
                        write("expired-before-first-send".toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, 42)
                }
                val receipt = runInterruptible(Dispatchers.IO) {
                    requireNotNull(sessions.getInboundQos2Receipt(publisherOwner, 42))
                }
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x62, encode { writeShort(42) })
                    publisher.readAcknowledgement(0x70, 42)
                    assertTrue(deliveryCommitted.await(5, TimeUnit.SECONDS),
                        "The outbound record must commit before holding the acceptance response")
                }
                val deadline = receipt.receivedAtMillis + 10_000
                withTimeout(15_000) {
                    while (System.currentTimeMillis() < deadline) {
                        delay((deadline - System.currentTimeMillis()).coerceIn(1, 25))
                    }
                }
                allowAcceptanceResponse.countDown()
                withTimeout(5_000) { completed.await() }
                runInterruptible(Dispatchers.IO) {
                    subscriber.writePacket(0xC0, byteArrayOf())
                    val response = subscriber.readPacket()
                    assertEquals(0xD0, response.first,
                        "An expired publication must not be sent when its acceptance response resumes")
                    assertEquals(0, response.second.size)
                }
                disconnect(subscriber, subscriberOwner)
                val replacement = connect(subscriberId, 4)
                assertTrue(replacement.second)
                val replacementOwner = owner(subscriberId)
                assertEquals(subscriberOwner.sessionId, replacementOwner.sessionId)
                runInterruptible(Dispatchers.IO) {
                    replacement.first.writePacket(0xC0, byteArrayOf())
                    val response = replacement.first.readPacket()
                    assertEquals(0xD0, response.first,
                        "Reconnect must not restart a previously elapsed publication expiry interval")
                    assertEquals(0, response.second.size)
                }
                assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(replacementOwner).outbound.isEmpty() })
            } finally {
                allowAcceptanceResponse.countDown()
            }
        }

    @Test
    fun `expiry during a committed reconnect replay response prevents expired PUBLISH`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/expiry/replay-response"
            val subscriberId = "qos2-expiry-replay-subscriber"
            val subscriber = connect(subscriberId, 4).first
            subscribe(subscriber, topic, 4)
            val previousOwner = owner(subscriberId)
            val publisher = connect("qos2-expiry-replay-publisher", 5).first
            val sessions = storage.ownedSessionStorage
            val packetId = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(42)
                    writeByte(5); writeByte(0x02); writeInt(10)
                    write("expired-during-replay".toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x50, 42)
                publisher.writePacket(0x62, encode { writeShort(42) })
                publisher.readAcknowledgement(0x70, 42)
                readPublication(subscriber.readPacket(), topic, "expired-during-replay", 0x32)
            }
            val accepted = runInterruptible(Dispatchers.IO) { sessions.snapshot(previousOwner).outbound.single() }
            val deadline = requireNotNull(accepted.expiresAtMillis)
            assertEquals(packetId, accepted.messageId)
            disconnect(subscriber, previousOwner)

            val replayCommitted = CountDownLatch(1)
            val allowReplayResponse = CountDownLatch(1)
            val holdFirstReplay = AtomicBoolean(true)
            val connectionReady = CompletableDeferred<Unit>()
            val ready = ReplayConnectionReadyHandler(subscriberId, connectionReady)
            val registry = Application.handlerRegistry
            registry.register(MessageType.CONNECT, ready, HandlerPosition.LAST)
            doAnswer { invocation ->
                val result = invocation.callRealMethod()
                if (holdFirstReplay.compareAndSet(true, false)) {
                    replayCommitted.countDown()
                    check(allowReplayResponse.await(30, TimeUnit.SECONDS)) {
                        "The test must release replay only after the original publication deadline"
                    }
                }
                result
            }.whenever(sessions).saveInflight(argThat {
                clientId == subscriberId && sessionId == previousOwner.sessionId && epoch > previousOwner.epoch
            }, eq(InflightDirection.OUTBOUND), argThat { messageId == packetId && retryCount > 0 })
            try {
                // CONNACK precedes replay, so keep its response gate separate from the
                // usual connect helper's short preparation timeout.
                val replacement = runInterruptible(Dispatchers.IO) {
                    Socket("127.0.0.1", port).apply {
                        soTimeout = 5_000
                        peers.add(this)
                        writePacket(0x10, encode {
                            writeUTF("MQTT"); writeByte(4); writeByte(0); writeShort(30); writeUTF(subscriberId)
                        })
                        val connack = readPacket()
                        assertEquals(0x20, connack.first)
                        assertEquals(1, connack.second[0].toInt(), "Reconnect must restore the original session")
                        assertEquals(0, connack.second[1].toInt())
                    }
                }
                assertTrue(runInterruptible(Dispatchers.IO) { replayCommitted.await(5, TimeUnit.SECONDS) },
                    "Replay must persist the same exchange before its storage response is held")
                withTimeout(15_000) {
                    while (System.currentTimeMillis() < deadline) {
                        delay((deadline - System.currentTimeMillis()).coerceIn(1, 25))
                    }
                }
                allowReplayResponse.countDown()
                withTimeout(5_000) { connectionReady.await() }
                runInterruptible(Dispatchers.IO) {
                    replacement.writePacket(0xC0, byteArrayOf())
                    val response = replacement.readPacket()
                    assertEquals(0xD0, response.first,
                        "Replay must recheck expiry after storage returns before writing DUP PUBLISH")
                    assertEquals(0, response.second.size)
                }
                val replacementOwner = owner(subscriberId)
                assertEquals(previousOwner.sessionId, replacementOwner.sessionId)
                assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(replacementOwner).outbound.isEmpty() },
                    "The expired exchange must be removed from durable outbound storage")
            } finally {
                allowReplayResponse.countDown()
                registry.unregister(MessageType.CONNECT, ready)
            }
        }

    @Test
    fun `QoS2 expiry starts at PUBLISH receipt and still completes the handshake after expiry`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/expiry/waiting"
            val subscriber = connect("qos2-expiry-subscriber", 5).first
            subscribe(subscriber, topic, 5)
            val publisher = connect("qos2-expiry-publisher", 5).first
            val source = owner("qos2-expiry-publisher")
            val sessions = storage.ownedSessionStorage
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(any(), any())
            runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(42)
                    writeByte(5); writeByte(0x02); writeInt(1)
                    write("expired-before-release".toByteArray())
                })
                publisher.readAcknowledgement(0x50, 42)
            }
            val receipt = runInterruptible(Dispatchers.IO) { requireNotNull(sessions.getInboundQos2Receipt(source, 42)) }
            delay((receipt.receivedAtMillis + 1_100 - System.currentTimeMillis()).coerceAtLeast(0))
            runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x62, encode { writeShort(42) })
                publisher.readAcknowledgement(0x70, 42)
            }
            val terminal = withTimeout(5_000) { completed.await() }
            assertEquals("qos2:${receipt.exchangeId}", terminal.publicationId)
            assertEquals(receipt.receivedAtMillis, terminal.expiryStartedAtMillis)
            runInterruptible(Dispatchers.IO) {
                subscriber.soTimeout = 200
                assertThrows(SocketTimeoutException::class.java) { subscriber.readPacket() }
            }
        }

    @ParameterizedTest(name = "retain={0}")
    @ValueSource(booleans = [false, true])
    fun `MQTT5 QoS1 expiry includes admission delay without live or retained delivery`(retain: Boolean) = withBroker {
        val topic = "qos1/expiry/admission/$retain"
        val subscriberId = "qos1-expiry-admission-subscriber-$retain"
        val subscriber = connect(subscriberId, 5).first
        subscribe(subscriber, topic, 5)
        val subscriberOwner = owner(subscriberId)
        val publisher = connect("qos1-expiry-admission-publisher-$retain", 5).first
        val packetId = 44
        if (retain) runInterruptible(Dispatchers.IO) {
            val previous = JsonPublishMessage(0, 1, false, true, topic,
                "older-retained-value".toByteArray(Charsets.UTF_8)).toMqttPublishMessage()
            storage.retainedMessageStorage.saveRetainedMessage(topic, previous)
            assertEquals("older-retained-value", requireNotNull(storage.retainedMessageStorage
                .getRetainedMessage(topic)).message.payload().toString(Charsets.UTF_8),
                "The retained replacement must begin with a real stored value that has no expiry")
        }
        val admissionEntered = CompletableDeferred<Long>()
        val allowAdmission = CompletableDeferred<Unit>()
        val admission = SlowExpiryAdmission(admissionEntered, allowAdmission)
        val registry = Application.handlerRegistry
        registry.registerPublishAdmission(admission, HandlerPosition.FIRST)
        try {
            runInterruptible(Dispatchers.IO) {
                publisher.writePacket(if (retain) 0x33 else 0x32, encode {
                    writeUTF(topic); writeShort(packetId)
                    writeByte(5); writeByte(0x02); writeInt(1)
                    write("expired-during-admission".toByteArray(Charsets.UTF_8))
                })
            }
            val enteredAt = withTimeout(5_000) { admissionEntered.await() }
            runInterruptible(Dispatchers.IO) {
                publisher.soTimeout = 200
                try {
                    assertThrows(SocketTimeoutException::class.java, { publisher.readPacket() },
                        "PUBACK must wait while admission is suspended")
                } finally {
                    publisher.soTimeout = 5_000
                }
            }
            delay((enteredAt + 1_100 - System.currentTimeMillis()).coerceAtLeast(0))
            allowAdmission.complete(Unit)
            runInterruptible(Dispatchers.IO) {
                val acknowledgement = publisher.readPacket()
                assertEquals(0x40, acknowledgement.first,
                    "An expired QoS1 publication must still complete its acknowledgement")
                val body = DataInputStream(acknowledgement.second.inputStream())
                assertEquals(packetId, body.readUnsignedShort())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                assertEquals(0, body.available())
            }
            // PUBACK follows the ordinary delivery and retained tails. Observe their
            // results immediately, without waiting for a restarted expiry interval.
            val response = runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0xC0, byteArrayOf())
                subscriber.readPacket()
            }
            val outbound = runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.snapshot(subscriberOwner).outbound
            }
            val retained = if (retain) runInterruptible(Dispatchers.IO) {
                val messages = storage.retainedMessageStorage
                messages.getRetainedMessage(topic) to messages.collectRetainedPages("qos1/expiry/admission/+")
            } else null
            assertAll("Expiry must include time spent waiting for publication admission",
                { assertEquals(0xD0, response.first, "The subscriber must receive PINGRESP without an expired PUBLISH") },
                { assertEquals(0, response.second.size) },
                { assertTrue(outbound.isEmpty(), "Expired admission must not create an outbound exchange") },
                { if (retained != null) assertNull(retained.first, "Exact retained lookup must not restart expiry") },
                { if (retained != null) assertTrue(retained.second.isEmpty(), "Wildcard retained lookup must not restart expiry") }
            )
        } finally {
            allowAdmission.complete(Unit)
            registry.unregister(MessageType.PUBLISH, admission)
        }
    }

    @Test
    fun `durable retained mutation preserves the original QoS2 publication expiry deadline`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/expiry/retained/original-deadline"
            val payload = "durable-retained-original-lifetime"
            val packetId = 46
            val publisherId = "durable-retained-expiry-publisher"
            val publisher = connect(publisherId, 5).first
            val source = owner(publisherId)
            val sessions = storage.ownedSessionStorage
            val saveEntered = CompletableDeferred<Long>()
            val allowSave = CountDownLatch(1)
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                saveEntered.complete(System.currentTimeMillis())
                check(allowSave.await(10, TimeUnit.SECONDS)) {
                    "The test must release the real retained save after its entry delay"
                }
                invocation.callRealMethod()
            }.whenever(sessions).applyRetainedPublication(
                argThat { sourceOwner == source && publication.topicName == topic })
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(argThat { publication.topicName == topic }, any())
            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x35, encode {
                        writeUTF(topic); writeShort(packetId)
                        writeByte(5); writeByte(0x02); writeInt(30)
                        write(payload.toByteArray(Charsets.UTF_8))
                    })
                    publisher.readAcknowledgement(0x50, packetId)
                }
                val receipt = runInterruptible(Dispatchers.IO) {
                    requireNotNull(sessions.getInboundQos2Receipt(source, packetId))
                }
                delay((receipt.receivedAtMillis + 1_250 - System.currentTimeMillis()).coerceAtLeast(0))
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x62, encode { writeShort(packetId) })
                    publisher.readAcknowledgement(0x70, packetId)
                }
                val enteredAt = withTimeout(5_000) { saveEntered.await() }
                delay((enteredAt + 1_100 - System.currentTimeMillis()).coerceAtLeast(0))
                allowSave.countDown()
                val publication = withTimeout(5_000) { completed.await() }
                assertEquals("qos2:${receipt.exchangeId}", publication.publicationId)
                assertEquals(receipt.receivedAtMillis, publication.expiryStartedAtMillis)
                assertEquals(30, publication.publication.toMqttPublishMessage().properties().getPublicationExpiryInterval(),
                    "The durable source must retain its original expiry interval")
                val expectedDeadline = receipt.receivedAtMillis + 30_000
                val (exact, wildcard) = runInterruptible(Dispatchers.IO) {
                    requireNotNull(storage.retainedMessageStorage.getRetainedMessage(topic)) to
                        requireNotNull(storage.retainedMessageStorage
                            .collectRetainedPages("qos2/expiry/retained/+")[topic])
                }
                assertAll("Durable retained acceptance must preserve the original absolute expiry",
                    { assertEquals(expectedDeadline, exact.expiresAtMillis) },
                    { assertEquals(expectedDeadline, wildcard.expiresAtMillis) },
                    { assertEquals(payload, exact.message.payload().toString(Charsets.UTF_8)) },
                    { assertEquals(payload, wildcard.message.payload().toString(Charsets.UTF_8)) }
                )
            } finally {
                allowSave.countDown()
            }
        }

    @Test
    fun `expired retained QoS2 first dispatch replaces the previous retained value`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/retained/expiry/first-dispatch/value"
            val filter = "qos2/retained/expiry/first-dispatch/+"
            val previous = connect("retained-expiry-previous-publisher", 4).first
            val publisherId = "retained-expiry-first-dispatch-publisher"
            val publisher = connect(publisherId, 5).first
            val source = owner(publisherId)
            val sessions = storage.ownedSessionStorage
            val packetId = 47
            val completed = CompletableDeferred<DurablePublication>()
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) completed.complete(invocation.getArgument(0))
                result
            }.whenever(sessions).completePublication(
                argThat { sourceOwner == source && publication.topicName == topic }, any())

            runInterruptible(Dispatchers.IO) {
                previous.writePacket(0x33, encode {
                    writeUTF(topic); writeShort(41); write("OLD".toByteArray(Charsets.UTF_8))
                })
                previous.readAcknowledgement(0x40, 41)
            }
            val (oldExact, oldWildcard) = runInterruptible(Dispatchers.IO) {
                requireNotNull(storage.retainedMessageStorage.getRetainedMessage(topic)) to
                    requireNotNull(storage.retainedMessageStorage.collectRetainedPages(filter)[topic])
            }
            assertEquals("OLD", oldExact.message.payload().toString(Charsets.UTF_8))
            assertEquals("OLD", oldWildcard.message.payload().toString(Charsets.UTF_8))
            assertNull(oldExact.expiresAtMillis, "The previous retained value must remain permanent until replaced")
            assertNull(oldWildcard.expiresAtMillis)

            runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x35, encode {
                    writeUTF(topic); writeShort(packetId)
                    writeByte(5); writeByte(0x02); writeInt(1)
                    write("expired-retained-A".toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x50, packetId)
            }
            val receipt = runInterruptible(Dispatchers.IO) {
                requireNotNull(sessions.getInboundQos2Receipt(source, packetId))
            }
            assertEquals(InboundQos2State.WAITING, receipt.state)
            val deadline = receipt.receivedAtMillis + 1_000
            delay((deadline + 100 - System.currentTimeMillis()).coerceAtLeast(0))
            assertTrue(System.currentTimeMillis() >= deadline,
                "PUBREL must follow the original publication deadline, before its first durable dispatch")
            runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readAcknowledgement(0x70, packetId)
            }
            val terminal = withTimeout(5_000) { completed.await() }
            assertEquals("qos2:${receipt.exchangeId}", terminal.publicationId)
            assertEquals(receipt.receivedAtMillis, terminal.expiryStartedAtMillis)
            assertEquals(1, terminal.attempt, "The expired replacement must complete on its first claimed attempt")
            val (exact, wildcard) = runInterruptible(Dispatchers.IO) {
                storage.retainedMessageStorage.getRetainedMessage(topic) to
                    storage.retainedMessageStorage.collectRetainedPages(filter)
            }
            assertAll("An expired first retained dispatch must still replace the permanent previous value",
                { assertNull(exact, "Exact lookup must not preserve OLD after the expired retained replacement") },
                { assertTrue(wildcard.isEmpty(), "Wildcard lookup must not preserve OLD after the expired retained replacement") }
            )
        }

    @Test
    fun `MQTT5 TCP Retain As Published preserves the original RETAIN flag on live delivery`() = withBroker {
        val topic = "retain-as-published/live"
        val defaultSubscriber = connect("rap-default-subscriber", 5, clean = true).first
        val rapSubscriber = connect("rap-enabled-subscriber", 5, clean = true).first
        val publisher = connect("rap-publisher", 5, clean = true).first

        runInterruptible(Dispatchers.IO) {
            defaultSubscriber.writePacket(0x82, mqtt5SubscribeBody(7, topic, byteArrayOf()))
            defaultSubscriber.readMqtt5SubAck(7, 1)
            // Subscription options 0x09 selects QoS 1 and sets Retain As Published (bit 3).
            rapSubscriber.writePacket(0x82, mqtt5SubscribeBody(7, topic, byteArrayOf(), options = 0x09))
            rapSubscriber.readMqtt5SubAck(7, 1)

            fun assertLiveDelivery(publishHeader: Int, packetId: Int, payload: String) {
                publisher.writePacket(publishHeader, mqtt5Qos1Or2PublishBody(packetId, topic, byteArrayOf(), payload))
                publisher.readMqtt5Acknowledgement(0x40, packetId)

                val defaultId = readMqtt5Publication(defaultSubscriber.readPacket(), topic, payload, 0x32)
                val rapId = readMqtt5Publication(rapSubscriber.readPacket(), topic, payload, publishHeader)
                defaultSubscriber.writePacket(0x40, encode { writeShort(defaultId) })
                rapSubscriber.writePacket(0x40, encode { writeShort(rapId) })
            }

            assertLiveDelivery(0x33, 19, "original-retain-set")
            assertLiveDelivery(0x32, 20, "original-retain-clear")
        }
    }

    @ParameterizedTest
    @CsvSource("0, true, true", "1, true, false", "2, false, false")
    fun `MQTT5 TCP Retain Handling evaluates new and existing subscriptions across reconnect`(
        retainHandling: Int,
        replayFirst: Boolean,
        replayReplacement: Boolean
    ) = withBroker {
        val topic = "retain-handling/value"
        val payload = "retained-value"
        val publisher = connect("retain-handling-publisher", 5).first
        val subscriberId = "retain-handling-subscriber"

        fun assertSubscription(peer: Socket, packetId: Int, identifier: Int, shouldReplay: Boolean) {
            val subscribe = packet(0x82, encode {
                writeShort(packetId)
                writeByte(2)
                writeByte(0x0B)
                writeVariableInteger(identifier)
                writeUTF(topic)
                writeByte(retainHandling shl 4) // Requested QoS is zero.
            })
            // This SUBACK is emitted after the first subscription's replay has completed.
            val barrier = packet(0x82, mqtt5SubscribeBody(packetId + 1, "retain-handling/barrier", byteArrayOf()))
            peer.getOutputStream().apply {
                write(subscribe + barrier)
                flush()
            }
            peer.readMqtt5SubAck(packetId, 0)
            if (shouldReplay) {
                val (header, bytes) = peer.readPacket()
                assertEquals(0x31, header, "A replay has RETAIN set and uses the lower subscribed QoS")
                val body = DataInputStream(bytes.inputStream())
                assertEquals(topic, body.readUTF())
                val properties = ByteArray(body.readVariableInteger()).also(body::readFully)
                assertTrue(properties.contentEquals(byteArrayOf(0x0B, identifier.toByte())),
                    "Retained replay carries the identifier from the SUBSCRIBE that triggered it")
                assertEquals(payload, body.readAllBytes().decodeToString())
            }
            peer.readMqtt5SubAck(packetId + 1, 1)
        }

        runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x33, mqtt5Qos1Or2PublishBody(43, topic, byteArrayOf(), payload))
            publisher.readMqtt5Acknowledgement(0x40, 43)
        }
        val subscriber = connect(subscriberId, 5).first
        runInterruptible(Dispatchers.IO) {
            assertSubscription(subscriber, packetId = 51, identifier = 23, shouldReplay = replayFirst)
            assertSubscription(subscriber, packetId = 53, identifier = 24, shouldReplay = replayReplacement)
        }
        val previousOwner = owner(subscriberId)
        disconnect(subscriber, previousOwner)
        val (restored, sessionPresent) = connect(subscriberId, 5)
        assertTrue(sessionPresent)
        assertEquals(previousOwner.sessionId, owner(subscriberId).sessionId)
        runInterruptible(Dispatchers.IO) {
            assertSubscription(restored, packetId = 55, identifier = 25, shouldReplay = replayReplacement)
        }
    }

    @ParameterizedTest
    @CsvSource("1, true", "2, false")
    fun `MQTT5 TCP Retain Handling 1 sees earlier entries for the same filter in one SUBSCRIBE`(
        firstRetainHandling: Int,
        replayFirst: Boolean
    ) = withBroker {
        val topic = "retain-handling/duplicate-filter"
        val payload = "retained-value"
        val publisher = connect("duplicate-filter-publisher", 5).first
        val subscriber = connect("duplicate-filter-subscriber", 5).first
        val packetId = 57
        val subscriptionIdentifier = 26

        runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x33, mqtt5Qos1Or2PublishBody(43, topic, byteArrayOf(), payload))
            publisher.readMqtt5Acknowledgement(0x40, 43)
            val request = packet(0x82, encode {
                writeShort(packetId)
                writeByte(2)
                writeByte(0x0B)
                writeVariableInteger(subscriptionIdentifier)
                writeUTF(topic)
                writeByte(firstRetainHandling shl 4) // First subscription requests QoS 0.
                writeUTF(topic)
                writeByte(0x11) // Replace the same filter with QoS 1.
            })
            val barrier = packet(0x82, mqtt5SubscribeBody(packetId + 1, "retain-handling/barrier", byteArrayOf()))
            subscriber.getOutputStream().apply {
                write(request + barrier)
                flush()
            }

            subscriber.readMqtt5SubAck(packetId, 0, 1)
            if (replayFirst) {
                val (header, bytes) = subscriber.readPacket()
                assertEquals(0x31, header, "Only the new filter triggers a retained replay at its requested QoS")
                val replay = DataInputStream(bytes.inputStream())
                assertEquals(topic, replay.readUTF())
                val properties = ByteArray(replay.readVariableInteger()).also(replay::readFully)
                assertTrue(properties.contentEquals(byteArrayOf(0x0B, subscriptionIdentifier.toByte())))
                assertEquals(payload, replay.readAllBytes().decodeToString())
            }
            subscriber.readMqtt5SubAck(packetId + 1, 1)

            publisher.writePacket(0x32, mqtt5Qos1Or2PublishBody(44, topic, byteArrayOf(), "live"))
            publisher.readMqtt5Acknowledgement(0x40, 44)
            val liveId = readMqtt5Publication(subscriber.readPacket(), topic, "live", 0x32)
            subscriber.writePacket(0x40, encode { writeShort(liveId) })
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `empty retained publication clears replay and reaches live subscribers`(protocol: Int) = withBroker {
        val topic = "retained/lifecycle/value"
        val sibling = "retained/lifecycle/sibling"
        val oldPayload = "old-value"
        val siblingPayload = "sibling-value"
        val publisher = connect("retained-lifecycle-publisher", protocol, clean = true).first

        fun publishRetained(packetId: Int, target: String, payload: String) {
            publisher.writePacket(0x33, encode {
                writeUTF(target)
                writeShort(packetId)
                if (protocol == 5) writeByte(0)
                write(payload.toByteArray(Charsets.UTF_8))
            })
            if (protocol == 5) publisher.readMqtt5Acknowledgement(0x40, packetId)
            else publisher.readAcknowledgement(0x40, packetId)
        }

        fun Socket.receivePublication(expectedTopic: String, payload: String, header: Int) {
            val packet = readPacket()
            val packetId = if (protocol == 5) readMqtt5Publication(packet, expectedTopic, payload, header)
                else readPublication(packet, expectedTopic, payload, header)
            writePacket(0x40, encode { writeShort(packetId) })
        }

        runInterruptible(Dispatchers.IO) {
            publishRetained(41, topic, oldPayload)
            publishRetained(42, sibling, siblingPayload)
        }
        val observer = connect("retained-lifecycle-observer", protocol, clean = true).first
        subscribe(observer, topic, protocol)
        runInterruptible(Dispatchers.IO) {
            observer.receivePublication(topic, oldPayload, 0x33)
            publishRetained(43, topic, "")
            observer.receivePublication(topic, "", 0x32)
        }

        val freshSubscriber = connect("retained-lifecycle-fresh", protocol, clean = true).first
        subscribe(freshSubscriber, "retained/lifecycle/+", protocol)
        runInterruptible(Dispatchers.IO) {
            freshSubscriber.receivePublication(sibling, siblingPayload, 0x33)
            // The second SUBACK follows the first subscription's retained replay on this socket.
            freshSubscriber.writePacket(0x82, encode {
                writeShort(8)
                if (protocol == 5) writeByte(0)
                writeUTF("retained/lifecycle/fence")
                writeByte(1)
            })
            if (protocol == 5) freshSubscriber.readMqtt5SubAck(8, 1)
            else freshSubscriber.readSubAck(8)
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `TCP QoS1 publish survives a clean subscriber closing during fanout`(protocol: Int) =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos1/closing-clean-subscriber"
            val payload = "live-delivery"
            val closingId = "qos1-closing-clean-subscriber"
            val closing = connect(closingId, protocol, clean = true).first
            val closingClient = requireNotNull(Application.clientManager.getClient(closingId))
            val healthy = connect("qos1-healthy-subscriber", protocol, clean = true).first
            subscribe(closing, topic, protocol)
            subscribe(healthy, topic, protocol)
            val publisher = connect("qos1-fanout-publisher", protocol, clean = true).first

            val outboundCommitted = CountDownLatch(1)
            val pendingDelivery = Promise.promise<Int>()
            val closingDelivery = spy(closingClient)
            doAnswer {
                outboundCommitted.countDown()
                pendingDelivery.future()
            }.whenever(closingDelivery).publishMessageFuture(any(), any(), any(), anyOrNull(), any(), anyOrNull())
            Application.clientManager.addClient(closingDelivery)
            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x32, encode {
                        writeUTF(topic)
                        writeShort(41)
                        if (protocol == 5) writeByte(0)
                        write(payload.toByteArray(Charsets.UTF_8))
                    })
                    assertTrue(outboundCommitted.await(5, TimeUnit.SECONDS),
                        "The closing subscriber must be selected and have a pending delivery")
                    Application.clientManager.addClient(closingClient)
                    closing.close()
                }
                withTimeout(5_000) { closingClient.awaitTransportClosed() }
                pendingDelivery.fail(SubscriberDisconnectedException(closingId))
            } finally {
                Application.clientManager.addClient(closingClient)
                if (!pendingDelivery.future().isComplete) pendingDelivery.fail(SubscriberDisconnectedException(closingId))
                Mockito.framework().clearInlineMock(closingDelivery)
            }

            runInterruptible(Dispatchers.IO) {
                if (protocol == 5) publisher.readMqtt5Acknowledgement(0x40, 41)
                else publisher.readAcknowledgement(0x40, 41)
                val packet = healthy.readPacket()
                val healthyId = if (protocol == 5) readMqtt5Publication(packet, topic, payload, 0x32)
                    else readPublication(packet, topic, payload, 0x32)
                healthy.writePacket(0x40, encode { writeShort(healthyId) })
            }
        }

    @Test
    fun `MQTT5 TCP QoS1 retained clear is delivered live only after deletion succeeds`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "retained/clear/value"
            val sibling = "retained/clear/sibling"
            val oldPayload = "old-value"
            val siblingPayload = "sibling-value"
            val publisherId = "retained-clear-publisher"
            val publisher = connect(publisherId, 5).first
            val publisherOwner = owner(publisherId)
            val observer = connect("retained-clear-observer", 5, clean = true).first
            val originalRetained = storage.retainedMessageStorage
            val retained = spy(originalRetained)
            val rejectFirstDeletion = AtomicBoolean(true)
            doReturn(retained).whenever(storage).retainedMessageStorage
            doAnswer { invocation ->
                if (rejectFirstDeletion.getAndSet(false)) error("Injected failure before retained deletion")
                invocation.callRealMethod()
            }.whenever(retained).removeRetainedMessage(eq(topic))

            fun Socket.receivePublication(expectedTopic: String, payload: String, header: Int) {
                val id = readMqtt5Publication(readPacket(), expectedTopic, payload, header)
                writePacket(0x40, encode { writeShort(id) })
            }

            fun Socket.assertReplayFinished() {
                // A second SUBACK is sent after the previous subscription's replay finishes.
                writePacket(0x82, mqtt5SubscribeBody(8, "retained/clear-barrier", byteArrayOf()))
                readMqtt5SubAck(8, 1)
            }

            try {
                subscribe(observer, topic, 5)
                val clear = mqtt5Qos1Or2PublishBody(43, topic, byteArrayOf(), "")
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x33, mqtt5Qos1Or2PublishBody(41, topic, byteArrayOf(), oldPayload))
                    publisher.readMqtt5Acknowledgement(0x40, 41)
                    observer.receivePublication(topic, oldPayload, 0x32)
                    publisher.writePacket(0x33, mqtt5Qos1Or2PublishBody(42, sibling, byteArrayOf(), siblingPayload))
                    publisher.readMqtt5Acknowledgement(0x40, 42)

                    publisher.writePacket(0x33, clear)
                    assertEquals(-1, publisher.getInputStream().read(), "Failed deletion closes the publisher without PUBACK")
                }
                assertFalse(rejectFirstDeletion.get(), "The clear must reach the injected deletion failure")
                awaitDisconnection(publisherOwner)

                val beforeRetry = connect("retained-clear-before-retry", 5, clean = true).first
                subscribe(beforeRetry, topic, 5)
                val markerPublisher = connect("retained-clear-marker", 5, clean = true).first
                runInterruptible(Dispatchers.IO) {
                    beforeRetry.receivePublication(topic, oldPayload, 0x33)
                    markerPublisher.writePacket(0x32, mqtt5Qos1Or2PublishBody(51, topic, byteArrayOf(), "after-failure"))
                    markerPublisher.readMqtt5Acknowledgement(0x40, 51)
                    // Any incorrectly delivered clear would precede the marker on the observer's TCP stream.
                    observer.receivePublication(topic, "after-failure", 0x32)
                }

                val (retryPublisher, sessionPresent) = connect(publisherId, 5)
                assertTrue(sessionPresent)
                runInterruptible(Dispatchers.IO) {
                    retryPublisher.writePacket(0x3B, clear) // DUP, QoS 1, RETAIN.
                    retryPublisher.readMqtt5Acknowledgement(0x40, 43)
                    observer.receivePublication(topic, "", 0x32)
                }
                Mockito.verify(retained, Mockito.times(2)).removeRetainedMessage(topic)

                val exact = connect("retained-clear-exact", 5, clean = true).first
                val wildcard = connect("retained-clear-wildcard", 5, clean = true).first
                subscribe(exact, topic, 5)
                subscribe(wildcard, "retained/clear/+", 5)
                runInterruptible(Dispatchers.IO) {
                    exact.assertReplayFinished()
                    wildcard.receivePublication(sibling, siblingPayload, 0x33)
                    wildcard.assertReplayFinished()
                }
            } finally {
                doReturn(originalRetained).whenever(storage).retainedMessageStorage
                Mockito.framework().clearInlineMock(retained)
            }
        }

    @Test
    // 通过真实 TCP 比较根级订阅的实时分发和保留消息回放集合。
    fun `MQTT5 TCP root topic filters agree for live delivery and retained replay`() = withBroker {
        val regularRoot = "ordinary"
        val regularLeaf = "ordinary/value"
        val leadingSlash = "/value"
        val twoEmptyLevels = "//value"
        val systemRoot = "\$SYS"
        val systemLeaf = "\$SYS/value"
        val expected = mapOf(
            "#" to setOf(regularRoot, regularLeaf, leadingSlash, twoEmptyLevels),
            "+" to setOf(regularRoot),
            "+/value" to setOf(regularLeaf, leadingSlash),
            "/+" to setOf(leadingSlash),
            "/value" to setOf(leadingSlash),
            "\$SYS/#" to setOf(systemRoot, systemLeaf)
        )
        val publisher = connect("root-filters-publisher", 5, clean = true).first
        val subscribers = expected.keys.mapIndexed { index, filter ->
            val peer = connect("root-filters-subscriber-$index", 5, clean = true).first
            subscribe(peer, filter, 5)
            peer to filter
        }
        val publications = listOf(regularRoot, regularLeaf, leadingSlash, twoEmptyLevels, systemRoot, systemLeaf)
            .associateWith { "payload for $it" }

        runInterruptible(Dispatchers.IO) {
            publications.entries.forEachIndexed { index, (topic, payload) ->
                val packetId = 100 + index
                publisher.writePacket(0x33, mqtt5Qos1Or2PublishBody(packetId, topic, byteArrayOf(), payload))
                publisher.readMqtt5Acknowledgement(0x40, packetId)
                for ((peer, filter) in subscribers) {
                    if (topic in expected.getValue(filter)) {
                        val id = readMqtt5Publication(peer.readPacket(), topic, payload, 0x32)
                        peer.writePacket(0x40, encode { writeShort(id) })
                    }
                }
            }
            // The publisher's PUBACK follows all live writes, so PING exposes queued extra deliveries.
            for ((peer, filter) in subscribers) {
                peer.writePacket(0xC0, byteArrayOf())
                assertEquals(0xD0, peer.readPacket().first, "Unexpected live delivery for $filter")
            }
        }

        for ((peer, filter) in subscribers) {
            subscribe(peer, filter, 5)
            runInterruptible(Dispatchers.IO) {
                val matchingTopics = expected.getValue(filter)
                val receivedTopics = List(matchingTopics.size) {
                    val publication = peer.readPacket()
                    val topic = DataInputStream(publication.second.inputStream()).readUTF()
                    assertTrue(topic in matchingTopics, "Unexpected retained topic $topic for $filter")
                    val id = readMqtt5Publication(publication, topic, publications.getValue(topic), 0x33)
                    peer.writePacket(0x40, encode { writeShort(id) })
                    topic
                }
                assertEquals(matchingTopics, receivedTopics.toSet(), "Retained topics for $filter")
                // The next SUBACK follows replay and catches any extra retained PUBLISH.
                peer.writePacket(0x82, mqtt5SubscribeBody(8, "root-filters/replay-barrier", byteArrayOf()))
                peer.readMqtt5SubAck(8, 1)
            }
        }
    }

    @ParameterizedTest
    @ValueSource(ints = [1, 10])
    // 分别验证接收额度和持久化字节不足时都能等待确认并继续回放。
    fun `MQTT5 TCP root retained replay waits for PUBACK without closing a slow subscriber`(receiveMaximum: Int) =
        withBroker(maxOutboundBytesPerSession = if (receiveMaximum == 1) 65_536L else 768L) {
            val publisher = connect("retained-window-publisher", 5, clean = true).first
            val expected = List(36) { index ->
                "retained/window/$index" to "payload $index ".padEnd(512, 'x')
            }.toMap()
            runInterruptible(Dispatchers.IO) {
                expected.entries.forEachIndexed { index, (topic, payload) ->
                    val packetId = index + 1
                    publisher.writePacket(0x33, mqtt5Qos1Or2PublishBody(packetId, topic, byteArrayOf(), payload))
                    publisher.readMqtt5Acknowledgement(0x40, packetId)
                }
            }

            val subscriberId = "retained-window-subscriber"
            val subscriber = connect(subscriberId, 5, receiveMaximum = receiveMaximum).first
            val subscriberOwner = owner(subscriberId)
            subscribe(subscriber, "#", 5)
            val received = linkedSetOf<String>()
            fun receiveRetained(): Int {
                val publication = subscriber.readPacket()
                val topic = DataInputStream(publication.second.inputStream()).readUTF()
                assertTrue(received.add(topic), "Retained replay duplicated $topic")
                return readMqtt5Publication(publication, topic, expected.getValue(topic), 0x33)
            }

            val firstPacketId = runInterruptible(Dispatchers.IO) {
                val packetId = receiveRetained()
                // This ordinary subscription has no retained matches.
                subscriber.writePacket(0x82, mqtt5SubscribeBody(8, "retained/window-control", byteArrayOf()))
                subscriber.readMqtt5SubAck(8, 1)
                packetId
            }
            val held = runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.snapshot(subscriberOwner).outbound
            }
            assertEquals(listOf(firstPacketId), held.map { it.messageId },
                "Only the first publication can occupy outbound storage before PUBACK")

            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0x40, encode { writeShort(firstPacketId) })
                repeat(expected.size - 1) {
                    val packetId = receiveRetained()
                    subscriber.writePacket(0x40, encode { writeShort(packetId) })
                }
            }
            assertEquals(expected.keys, received)
            withTimeout(5_000) {
                while (!runInterruptible(Dispatchers.IO) {
                    storage.ownedSessionStorage.snapshot(subscriberOwner).outbound.isEmpty()
                }) delay(10)
            }
        }

    @Test
    // 退订后可完成已经发送的 QoS 1 交换，其余消息停止回放。
    fun `MQTT5 TCP unsubscribe stops retained replay paused for PUBACK`() = withBroker {
        val publisher = connect("retained-unsubscribe-publisher", 5, clean = true).first
        val topics = listOf("retained/unsubscribe/first", "retained/unsubscribe/second")
        val payload = "retained payload"
        runInterruptible(Dispatchers.IO) {
            topics.forEachIndexed { index, topic ->
                val packetId = index + 1
                publisher.writePacket(0x33, mqtt5Qos1Or2PublishBody(packetId, topic, byteArrayOf(), payload))
                publisher.readMqtt5Acknowledgement(0x40, packetId)
            }
        }

        val subscriberId = "retained-unsubscribe-subscriber"
        val subscriber = connect(subscriberId, 5, receiveMaximum = 1).first
        val subscriberOwner = owner(subscriberId)
        subscribe(subscriber, "#", 5)
        runInterruptible(Dispatchers.IO) {
            val publication = subscriber.readPacket()
            val topic = DataInputStream(publication.second.inputStream()).readUTF()
            assertTrue(topic in topics)
            val firstPacketId = readMqtt5Publication(publication, topic, payload, 0x33)
            subscriber.writePacket(0xA2, encode {
                writeShort(8)
                writeByte(0)
                writeUTF("#")
            })
            val (header, body) = subscriber.readPacket()
            assertEquals(0xB0, header)
            DataInputStream(body.inputStream()).use { acknowledgement ->
                assertEquals(8, acknowledgement.readUnsignedShort())
                acknowledgement.skipNBytes(acknowledgement.readVariableInteger().toLong())
                assertEquals(0, acknowledgement.readUnsignedByte())
                assertEquals(0, acknowledgement.available())
            }

            subscriber.writePacket(0x40, encode { writeShort(firstPacketId) })
            subscriber.subscribeWithoutRetainedReplay(9, "retained/unsubscribe-control")
        }
        assertTrue(runInterruptible(Dispatchers.IO) {
            storage.ownedSessionStorage.snapshot(subscriberOwner).outbound.isEmpty()
        }, "No retained replay should enter the outbound window after unsubscribing")
    }

    @Test
    // 断线后只恢复已经进入 QoS 1 持久交换的消息，停止旧连接尚未发送的回放。
    fun `MQTT5 TCP disconnect discards unsent retained replay and preserves the accepted exchange`() =
        withBroker(maxOutboundBytesPerSession = 768) {
            val publisher = connect("retained-close-publisher", 5, clean = true).first
            val payload = "retained payload".padEnd(512, 'x')
            val topics = List(3) { "retained/close/$it" }
            runInterruptible(Dispatchers.IO) {
                topics.forEachIndexed { index, topic ->
                    val packetId = index + 1
                    publisher.writePacket(0x33, mqtt5Qos1Or2PublishBody(packetId, topic, byteArrayOf(), payload))
                    publisher.readMqtt5Acknowledgement(0x40, packetId)
                }
            }

            val subscriberId = "retained-close-subscriber"
            val subscriber = connect(subscriberId, 5, receiveMaximum = 1).first
            val previousOwner = owner(subscriberId)
            subscribe(subscriber, "#", 5)
            val (firstTopic, firstPacketId) = runInterruptible(Dispatchers.IO) {
                val publication = subscriber.readPacket()
                val topic = DataInputStream(publication.second.inputStream()).readUTF()
                assertTrue(topic in topics)
                val packetId = readMqtt5Publication(publication, topic, payload, 0x33)
                subscriber.subscribeWithoutRetainedReplay(8, "retained/close-control")
                subscriber.close()
                topic to packetId
            }
            awaitDisconnection(previousOwner)

            val (restored, sessionPresent) = connect(subscriberId, 5, receiveMaximum = 1)
            assertTrue(sessionPresent)
            val currentOwner = owner(subscriberId)
            assertEquals(previousOwner.sessionId, currentOwner.sessionId)
            val pending = runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.snapshot(currentOwner).outbound
            }
            assertEquals(listOf(firstPacketId), pending.map { it.messageId })
            runInterruptible(Dispatchers.IO) {
                assertEquals(firstPacketId, readMqtt5Publication(restored.readPacket(), firstTopic, payload, 0x3B))
                restored.writePacket(0x40, encode { writeShort(firstPacketId) })
                restored.subscribeWithoutRetainedReplay(9, "retained/reconnect-control")
            }
            assertTrue(runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.snapshot(currentOwner).outbound.isEmpty()
            }, "The old connection's unsent retained replay must not enter the restored outbound window")
        }

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `retained exact replay preserves expiry across a delayed query response`(protocol: Int) =
        retainedReplayPreservesExpiry(protocol, wildcard = false)

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `retained wildcard replay preserves expiry across a delayed query response`(protocol: Int) =
        retainedReplayPreservesExpiry(protocol, wildcard = true)

    private fun retainedReplayPreservesExpiry(protocol: Int, wildcard: Boolean) = withBroker(spyOwnedStorage = true) {
        val topic = "retained/expiry/query/$protocol/value"
        val filter = if (wildcard) "retained/expiry/query/$protocol/+" else topic
        val subscriberId = "retained-query-expiry-subscriber-$protocol-$wildcard"
        val subscriber = connect(subscriberId, protocol).first
        val subscriberOwner = owner(subscriberId)
        val publisher = connect("retained-query-expiry-publisher", 5).first
        val originalRetained = storage.retainedMessageStorage
        val retained = spy(originalRetained)
        val queryReturned = CompletableDeferred<RetainedReplayPage>()
        val allowQueryReturn = CountDownLatch(1)
        doReturn(retained).whenever(storage).retainedMessageStorage
        doAnswer { invocation ->
            val page = invocation.callRealMethod() as RetainedReplayPage
            queryReturned.complete(page)
            check(allowQueryReturn.await(15, TimeUnit.SECONDS)) {
                "The test must release the real retained query after the original expiry deadline"
            }
            page
        }.whenever(retained).readRetainedPage(eq(filter), isNull(), any())
        try {
            val acknowledgedAt = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x33, encode {
                    writeUTF(topic); writeShort(45)
                    writeByte(5); writeByte(0x02); writeInt(5)
                    write("expires-before-retained-replay".toByteArray(Charsets.UTF_8))
                })
                val acknowledgement = publisher.readPacket()
                assertEquals(0x40, acknowledgement.first)
                val body = DataInputStream(acknowledgement.second.inputStream())
                assertEquals(45, body.readUnsignedShort())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                assertEquals(0, body.available())
                System.currentTimeMillis()
            }
            runInterruptible(Dispatchers.IO) {
                // Start preflight without reading yet: the query deliberately
                // outlives the socket's ordinary five-second read timeout.
                subscriber.writePacket(0x82, encode {
                    writeShort(7)
                    if (protocol == 5) {
                        writeByte(2); writeByte(0x0B); writeByte(17)
                    }
                    writeUTF(filter); writeByte(1)
                })
            }
            val queried = withTimeout(5_000) { queryReturned.await() }
            assertEquals(listOf(topic), queried.messages.map { it.message.topicName() },
                "The real retained query must return the unexpired seed before its response is delayed")
            // PUBACK is later than the original receipt and retained write, so
            // this upper bound crosses that deadline without inventing a clock.
            delay((acknowledgedAt + 5_100 - System.currentTimeMillis()).coerceAtLeast(0))
            allowQueryReturn.countDown()
            runInterruptible(Dispatchers.IO) {
                val suback = subscriber.readPacket()
                assertEquals(0x90, suback.first)
                assertEquals(1, suback.second.last().toInt(), "Expiry must not reject the subscription")
            }
            // PING bypasses the actor. A second empty subscription's SUBACK
            // fences the first subscription's retained replay before PING.
            subscribe(subscriber, "retained/expiry/fence/$protocol", protocol)
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0xC0, byteArrayOf())
                val response = subscriber.readPacket()
                assertEquals(0xD0, response.first, "An expired retained query result must not produce PUBLISH")
                assertEquals(0, response.second.size)
            }
            assertTrue(runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.snapshot(subscriberOwner).outbound.isEmpty()
            }, "Retained replay must not create an exchange after the original message expiry")
        } finally {
            allowQueryReturn.countDown()
            doReturn(originalRetained).whenever(storage).retainedMessageStorage
            Mockito.framework().clearInlineMock(retained)
        }
    }

    @Test
    fun `QoS2 expiry includes admission delay while the expired exchange still completes its handshake`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "qos2/expiry/admission"
            val packetId = 43
            val subscriber = connect("qos2-expiry-admission-subscriber", 5).first
            subscribe(subscriber, topic, 5)
            val publisher = connect("qos2-expiry-admission-publisher", 5).first
            val source = owner("qos2-expiry-admission-publisher")
            val sessions = storage.ownedSessionStorage
            val admissionEntered = CompletableDeferred<Long>()
            val allowAdmission = CompletableDeferred<Unit>()
            val completed = CompletableDeferred<DurablePublication>()
            val completions = CopyOnWriteArrayList<DurablePublication>()
            Application.handlerRegistry.registerPublishAdmission(
                SlowExpiryAdmission(admissionEntered, allowAdmission), HandlerPosition.FIRST)
            doAnswer { invocation ->
                val result = invocation.callRealMethod() as Boolean
                if (result) {
                    val publication = invocation.getArgument<DurablePublication>(0)
                    completions += publication
                    completed.complete(publication)
                }
                result
            }.whenever(sessions).completePublication(any(), any())
            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x34, encode {
                        writeUTF(topic); writeShort(packetId)
                        writeByte(5); writeByte(0x02); writeInt(1)
                        write("expired-during-admission".toByteArray())
                    })
                }
                val enteredAt = withTimeout(5_000) { admissionEntered.await() }
                runInterruptible(Dispatchers.IO) {
                    publisher.soTimeout = 200
                    try {
                        assertThrows(SocketTimeoutException::class.java, { publisher.readPacket() },
                            "PUBREC must wait while admission is suspended")
                    } finally {
                        publisher.soTimeout = 5_000
                    }
                }
                delay((enteredAt + 1_100 - System.currentTimeMillis()).coerceAtLeast(0))
                allowAdmission.complete(Unit)
                runInterruptible(Dispatchers.IO) { publisher.readAcknowledgement(0x50, packetId) }
                val receipt = runInterruptible(Dispatchers.IO) {
                    requireNotNull(sessions.getInboundQos2Receipt(source, packetId))
                }
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x62, encode { writeShort(packetId) })
                    publisher.readAcknowledgement(0x70, packetId)
                }
                val terminal = withTimeout(5_000) { completed.await() }
                assertEquals("qos2:${receipt.exchangeId}", terminal.publicationId,
                    "The expired exchange must complete the exact work accepted by PUBREL")
                assertEquals(receipt.receivedAtMillis, terminal.expiryStartedAtMillis)
                assertEquals(1, completions.size)
                assertTrue(receipt.receivedAtMillis <= enteredAt,
                    "Publication expiry must include time spent waiting inside admission")
                runInterruptible(Dispatchers.IO) {
                    subscriber.soTimeout = 200
                    assertThrows(SocketTimeoutException::class.java, { subscriber.readPacket() },
                        "The dispatcher must not deliver a publication that expired during admission")
                }
            } finally {
                allowAdmission.complete(Unit)
            }
        }

    private class ReplayConnectionReadyHandler(
        private val clientId: String,
        private val ready: CompletableDeferred<Unit>
    ) : StepHandler<ConnectMessage>() {
        override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
            next()
            if (context.message.endpoint.clientIdentifier() == clientId) ready.complete(Unit)
        }
    }

    private class SlowExpiryAdmission(
        private val entered: CompletableDeferred<Long>,
        private val allowAdmission: CompletableDeferred<Unit>
    ) : StepHandler<io.vertx.mqtt.messages.MqttPublishMessage>() {
        override suspend fun handle(context: ChainContext<io.vertx.mqtt.messages.MqttPublishMessage>, next: suspend () -> Unit) {
            entered.complete(System.currentTimeMillis())
            allowAdmission.await()
            next()
        }
    }

    @Test
    fun `QoS1 PUBACK waits for owned local delivery and consecutive publications keep the subscriber connected`() =
        withBroker(maxReceivePending = 1, spyOwnedStorage = true) {
            val topic = "admission/local/value"
            val subscriber = connect("admission-subscriber", 4).first
            subscribe(subscriber, topic, 4)
            val publisher = connect("admission-publisher", 4, clean = true).first
            val sessions = storage.ownedSessionStorage
            val entered = CountDownLatch(1)
            val release = CountDownLatch(1)
            val firstWrite = AtomicBoolean(true)
            doAnswer { invocation ->
                if (firstWrite.compareAndSet(true, false)) {
                    entered.countDown()
                    check(release.await(5, TimeUnit.SECONDS)) { "The test did not release the owned write" }
                }
                invocation.callRealMethod()
            }.whenever(sessions).saveInflight(any(), eq(InflightDirection.OUTBOUND), any())
            try {
                runInterruptible(Dispatchers.IO) {
                    repeat(2) { index ->
                        publisher.writePacket(0x32, encode {
                            writeUTF(topic)
                            writeShort(19 + index)
                            write("publication-$index".toByteArray(Charsets.UTF_8))
                        })
                    }
                    assertTrue(entered.await(5, TimeUnit.SECONDS), "The first real owned write must enter")
                    publisher.soTimeout = 200
                    assertThrows(SocketTimeoutException::class.java, {
                        publisher.readPacket()
                    }, "A publisher must not observe PUBACK before local durable acceptance")
                    publisher.soTimeout = 5_000
                }
            } finally {
                release.countDown()
            }

            runInterruptible(Dispatchers.IO) {
                // Neither subscriber PUBACK has been sent. Acceptance must wait only
                // for the actual write, so a self-subscribing publisher can also progress.
                repeat(2) { index ->
                    val acknowledgement = publisher.readPacket()
                    assertEquals(0x40, acknowledgement.first)
                    assertEquals(19 + index, DataInputStream(acknowledgement.second.inputStream()).readUnsignedShort())
                }
                val packetIds = mutableSetOf<Int>()
                repeat(2) { index ->
                    val delivery = subscriber.readPacket()
                    assertEquals(0x32, delivery.first)
                    val body = DataInputStream(delivery.second.inputStream())
                    assertEquals(topic, body.readUTF())
                    packetIds += body.readUnsignedShort()
                    assertEquals("publication-$index", String(body.readAllBytes(), Charsets.UTF_8))
                }
                assertEquals(2, packetIds.size, "Both unacknowledged deliveries require independent packet identifiers")
                packetIds.forEach { id -> subscriber.writePacket(0x40, byteArrayOf((id ushr 8).toByte(), id.toByte())) }
                subscriber.writePacket(0xC0, byteArrayOf())
                assertEquals(0xD0, subscriber.readPacket().first, "The subscriber must remain usable after both deliveries")
            }
        }

    @ParameterizedTest
    @ValueSource(ints = [1, 30])
    fun `a slow owned delivery applies TCP backpressure without discarding a pipelined burst`(keepAliveSeconds: Int) =
        withBroker(spyOwnedStorage = true) {
            val topic = "ingress/burst"
            val subscriber = connect("burst-subscriber", 4).first
            subscribe(subscriber, topic, 4)
            val publisher = connect("burst-publisher", 4, clean = true, keepAliveSeconds = keepAliveSeconds).first
            val sessions = storage.ownedSessionStorage
            val entered = CountDownLatch(1)
            val release = CountDownLatch(1)
            val firstWrite = AtomicBoolean(true)
            doAnswer { invocation ->
                if (firstWrite.compareAndSet(true, false)) {
                    entered.countDown()
                    check(release.await(10, TimeUnit.SECONDS)) { "The test did not release the owned write" }
                }
                invocation.callRealMethod()
            }.whenever(sessions).saveInflight(any(), eq(InflightDirection.OUTBOUND), any())
            val count = 12_000
            try {
                runInterruptible(Dispatchers.IO) {
                    publisher.writePacket(0x32, encode {
                        writeUTF(topic)
                        writeShort(19)
                        write("first".toByteArray(Charsets.UTF_8))
                    })
                    assertTrue(entered.await(5, TimeUnit.SECONDS))
                    // One socket write deliberately contains more packets than the
                    // actor's hard capacity. Pausing must also stop buffered delivery.
                    val burst = encode {
                        repeat(count) { index ->
                            val body = encode {
                                writeUTF(topic)
                                write("burst-$index".toByteArray(Charsets.UTF_8))
                            }
                            require(body.size < 128)
                            writeByte(0x30)
                            writeByte(body.size)
                            write(body)
                        }
                    }
                    publisher.getOutputStream().write(burst)
                    publisher.getOutputStream().flush()
                    publisher.soTimeout = if (keepAliveSeconds == 1) 3_000 else 200
                    assertThrows(SocketTimeoutException::class.java, { publisher.readPacket() },
                        "A blocked consumer must apply backpressure while keeping the publisher connected")
                    publisher.soTimeout = 5_000
                }
            } finally {
                release.countDown()
            }
            runInterruptible(Dispatchers.IO) {
                assertEquals(0x40, publisher.readPacket().first)
                val first = subscriber.readPacket()
                assertEquals(0x32, first.first)
                val firstBody = DataInputStream(first.second.inputStream())
                assertEquals(topic, firstBody.readUTF())
                val packetId = firstBody.readUnsignedShort()
                assertEquals("first", String(firstBody.readAllBytes(), Charsets.UTF_8))
                subscriber.writePacket(0x40, byteArrayOf((packetId ushr 8).toByte(), packetId.toByte()))
                repeat(count) { index ->
                    val delivery = subscriber.readPacket()
                    assertEquals(0x30, delivery.first)
                    val body = DataInputStream(delivery.second.inputStream())
                    assertEquals(topic, body.readUTF())
                    assertEquals("burst-$index", String(body.readAllBytes(), Charsets.UTF_8))
                }
                publisher.writePacket(0xC0, byteArrayOf())
                assertEquals(0xD0, publisher.readPacket().first)
                if (keepAliveSeconds == 1) {
                    assertEquals(-1, publisher.getInputStream().read(),
                        "A silent peer must still expire after broker backpressure has ended")
                }
            }
        }

    @Test
    fun `MQTT5 TCP No Local suppresses self delivery and allows publications from another client`() = withBroker {
        val topic = "subscription/no-local"
        val subscriber = connect("no-local-subscriber", 5, clean = true).first
        val publisher = connect("no-local-publisher", 5, clean = true).first

        runInterruptible(Dispatchers.IO) {
            // Subscription options 0x05 selects QoS 1 and sets No Local (bit 2).
            subscriber.writePacket(0x82, mqtt5SubscribeBody(7, topic, byteArrayOf(), options = 0x05))
            subscriber.readMqtt5SubAck(7, 1)

            subscriber.writePacket(0x32, mqtt5Qos1Or2PublishBody(19, topic, byteArrayOf(), "self-publication"))
            // PUBACK follows local routing, so any self delivery would precede the external one.
            subscriber.readMqtt5Acknowledgement(0x40, 19)

            val payload = "publication-from-another-client"
            publisher.writePacket(0x32, mqtt5Qos1Or2PublishBody(20, topic, byteArrayOf(), payload))
            publisher.readMqtt5Acknowledgement(0x40, 20)
            val packetId = readMqtt5Publication(subscriber.readPacket(), topic, payload, 0x32)
            subscriber.writePacket(0x40, encode { writeShort(packetId) })
        }
    }

    @Test
    fun `a self subscribing publisher progresses before acknowledging its own QoS1 deliveries`() = withBroker {
        val topic = "ingress/self"
        val peer = connect("self-publisher", 4).first
        subscribe(peer, topic, 4)
        runInterruptible(Dispatchers.IO) {
            repeat(2) { index ->
                peer.writePacket(0x32, encode {
                    writeUTF(topic)
                    writeShort(19 + index)
                    write("self-$index".toByteArray(Charsets.UTF_8))
                })
            }
            val acknowledgements = mutableSetOf<Int>()
            val deliveries = mutableListOf<String>()
            val deliveryIds = mutableSetOf<Int>()
            repeat(4) {
                val packet = peer.readPacket()
                val body = DataInputStream(packet.second.inputStream())
                when (packet.first) {
                    0x40 -> acknowledgements += body.readUnsignedShort()
                    0x32 -> {
                        assertEquals(topic, body.readUTF())
                        deliveryIds += body.readUnsignedShort()
                        deliveries += String(body.readAllBytes(), Charsets.UTF_8)
                    }
                    else -> error("Unexpected self-delivery packet: ${packet.first}")
                }
            }
            assertEquals(setOf(19, 20), acknowledgements)
            assertEquals(listOf("self-0", "self-1"), deliveries)
            assertEquals(2, deliveryIds.size)
            deliveryIds.forEach { id -> peer.writePacket(0x40, byteArrayOf((id ushr 8).toByte(), id.toByte())) }
            peer.writePacket(0xC0, byteArrayOf())
            assertEquals(0xD0, peer.readPacket().first)
        }
    }

    @Test
    fun `mixed outbound acknowledgements commit in FIFO order before reconnect replay`() = withBroker(spyOwnedStorage = true) {
        val topic = "ack/success/value"
        val clientId = "ack-success-subscriber"
        val subscriber = connect(clientId, 4).first
        subscribe(subscriber, topic, 4, qos = 2)
        val previousOwner = owner(clientId)
        val publisher = connect("ack-success-publisher", 4, clean = true).first
        val acknowledged = publishToSubscriber(publisher, subscriber, topic, 1, 101, "acknowledged")
        val received = publishToSubscriber(publisher, subscriber, topic, 2, 102, "received")
        val completed = publishToSubscriber(publisher, subscriber, topic, 2, 103, "completed")
        val afterFence = publishToSubscriber(publisher, subscriber, topic, 2, 104, "after-fence")
        runInterruptible(Dispatchers.IO) {
            subscriber.writePacket(0x50, encode { writeShort(completed) })
            subscriber.readAcknowledgement(0x62, completed)
        }

        val holdEntered = CountDownLatch(1)
        val releaseHold = CountDownLatch(1)
        val fenceEntered = CountDownLatch(1)
        val releaseFence = CountDownLatch(1)
        val sessions = storage.ownedSessionStorage
        doAnswer { invocation ->
            val filters = invocation.getArgument<List<SubscriptionRecord>>(1).map { it.topicFilter }
            if ("ack/success/hold" in filters) {
                holdEntered.countDown()
                check(releaseHold.await(10, TimeUnit.SECONDS)) { "The test did not release the actor hold" }
            }
            if ("ack/success/fence" in filters) {
                fenceEntered.countDown()
                check(releaseFence.await(10, TimeUnit.SECONDS)) { "The test did not release the subscription fence" }
            }
            invocation.callRealMethod()
        }.whenever(sessions).subscribe(eq(previousOwner), any())
        try {
            runInterruptible(Dispatchers.IO) {
                subscriber.getOutputStream().write(subscriptionPacket(8, "ack/success/hold"))
                subscriber.getOutputStream().flush()
                assertTrue(holdEntered.await(5, TimeUnit.SECONDS))
                subscriber.getOutputStream().write(encode {
                    write(packet(0x40, encode { writeShort(acknowledged) }))
                    write(packet(0x50, encode { writeShort(received) }))
                    write(packet(0x70, encode { writeShort(completed) }))
                    write(subscriptionPacket(9, "ack/success/fence"))
                    write(packet(0x50, encode { writeShort(afterFence) }))
                    write(packet(0xC0, byteArrayOf()))
                })
                subscriber.getOutputStream().flush()
                // PINGRESP bypasses the actor: it proves the burst has been decoded,
                // while the public subscription operation still holds actor execution.
                assertEquals(0xD0, subscriber.readPacket().first)
            }
            releaseHold.countDown()
            assertTrue(runInterruptible(Dispatchers.IO) { fenceEntered.await(5, TimeUnit.SECONDS) })
            val committed = runInterruptible(Dispatchers.IO) { sessions.snapshot(previousOwner).outbound.associateBy { it.messageId } }
            assertEquals(setOf(received, afterFence), committed.keys,
                "PUBACK and PUBCOMP before SUBSCRIBE must already be durable")
            assertEquals(InflightStatus.WAITING_FOR_PUBCOMP, committed.getValue(received).status)
            assertEquals(InflightStatus.WAITING_FOR_PUBREC, committed.getValue(afterFence).status,
                "An acknowledgement after SUBSCRIBE must not cross the subscription fence")
            releaseFence.countDown()
            runInterruptible(Dispatchers.IO) {
                subscriber.readSubAck(8)
                subscriber.readAcknowledgement(0x62, received)
                subscriber.readSubAck(9)
                subscriber.readAcknowledgement(0x62, afterFence)
            }
        } finally {
            releaseHold.countDown()
            releaseFence.countDown()
        }

        disconnect(subscriber, previousOwner)
        val replacement = connect(clientId, 4)
        assertTrue(replacement.second)
        runInterruptible(Dispatchers.IO) {
            val replayed = (1..2).map {
                val replay = replacement.first.readPacket()
                assertEquals(0x62, replay.first, "Only unfinished QoS 2 exchanges may replay")
                DataInputStream(replay.second.inputStream()).readUnsignedShort()
            }.toSet()
            assertEquals(setOf(received, afterFence), replayed, "Reconnect must retain the original packet identifiers")
            replayed.forEach { id -> replacement.first.writePacket(0x70, encode { writeShort(id) }) }
        }
        subscribe(replacement.first, "ack/success/finished", 4)
        val currentOwner = owner(clientId)
        assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() })
    }

    @Test
    fun `acknowledgements decoded before transport close commit in FIFO order before reconnect replay`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "ack/closed/value"
            val clientId = "ack-closed-subscriber"
            val subscriber = connect(clientId, 4).first
            subscribe(subscriber, topic, 4, qos = 2)
            val previousOwner = owner(clientId)
            val runtime = requireNotNull(Application.clientManager.getClient(clientId))
            val publisher = connect("ack-closed-publisher", 4, clean = true).first
            val acknowledged = publishToSubscriber(publisher, subscriber, topic, 1, 101, "acknowledged")
            val received = publishToSubscriber(publisher, subscriber, topic, 2, 102, "received")
            val completed = publishToSubscriber(publisher, subscriber, topic, 2, 103, "completed")
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0x50, encode { writeShort(completed) })
                subscriber.readAcknowledgement(0x62, completed)
            }

            val commitEntered = CountDownLatch(1)
            val releaseCommit = CountDownLatch(1)
            val sessions = storage.ownedSessionStorage
            doAnswer { invocation ->
                commitEntered.countDown()
                check(releaseCommit.await(10, TimeUnit.SECONDS)) { "The test did not release the physical ACK commit" }
                invocation.callRealMethod()
            }.whenever(sessions).removeInflight(eq(previousOwner), eq(InflightDirection.OUTBOUND), eq(acknowledged))
            try {
                runInterruptible(Dispatchers.IO) {
                    subscriber.writePacket(0x40, encode { writeShort(acknowledged) })
                    assertTrue(commitEntered.await(5, TimeUnit.SECONDS),
                        "The first ACK must retain its physical commit while later ACKs are decoded")
                    subscriber.getOutputStream().write(encode {
                        write(packet(0x50, encode { writeShort(received) }))
                        write(packet(0x70, encode { writeShort(completed) }))
                        write(packet(0xC0, byteArrayOf()))
                    })
                    subscriber.getOutputStream().flush()
                    assertEquals(0xD0, subscriber.readPacket().first,
                        "The later ACKs must be decoded before the peer closes")
                    subscriber.close()
                }
                // Observe the public native-close latch while the first ACK still owns
                // its storage operation; no queued ACK may be invalidated by that callback.
                withTimeout(5_000) { runtime.awaitTransportClosed() }
            } finally {
                releaseCommit.countDown()
            }
            awaitDisconnection(previousOwner)

            val replacement = connect(clientId, 4)
            assertTrue(replacement.second)
            val currentOwner = owner(clientId)
            val restored = runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.associateBy { it.messageId } }
            assertEquals(setOf(received), restored.keys,
                "PUBACK and PUBCOMP decoded before Close must commit; only PUBREC needs a recoverable PUBREL")
            assertEquals(InflightStatus.WAITING_FOR_PUBCOMP, restored.getValue(received).status)
            runInterruptible(Dispatchers.IO) {
                replacement.first.readAcknowledgement(0x62, received)
                replacement.first.writePacket(0x70, encode { writeShort(received) })
            }
            subscribe(replacement.first, "ack/closed/finished", 4)
            assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() })
        }

    @Test
    fun `MQTT5 reconnect keeps a committed PUBREC phase when its storage response is lost`() =
        withBroker(spyOwnedStorage = true) {
            val topic = "ack/committed-pubrec-lost-response"
            val clientId = "committed-pubrec-lost-response-subscriber"
            val subscriber = connect(clientId, 5).first
            subscribe(subscriber, topic, 5, qos = 2)
            val previousOwner = owner(clientId)
            val publisher = connect("committed-pubrec-lost-response-publisher", 4).first
            val sessions = storage.ownedSessionStorage

            fun readDelivery(packet: Pair<Int, ByteArray>, payload: String, duplicate: Boolean): Int {
                assertEquals(if (duplicate) 0x3C else 0x34, packet.first)
                val body = DataInputStream(packet.second.inputStream())
                assertEquals(topic, body.readUTF())
                val packetId = body.readUnsignedShort()
                assertEquals(2, body.readUnsignedByte())
                assertEquals(0x0B, body.readUnsignedByte())
                assertEquals(17, body.readUnsignedByte())
                assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
                return packetId
            }
            fun readRelease(packet: Pair<Int, ByteArray>, packetId: Int) {
                assertEquals(0x62, packet.first)
                val body = DataInputStream(packet.second.inputStream())
                assertEquals(packetId, body.readUnsignedShort())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                assertEquals(0, body.available())
            }
            suspend fun publish(packetId: Int, payload: String): Int = runInterruptible(Dispatchers.IO) {
                publisher.writePacket(0x34, encode {
                    writeUTF(topic); writeShort(packetId); write(payload.toByteArray(Charsets.UTF_8))
                })
                publisher.readAcknowledgement(0x50, packetId)
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readAcknowledgement(0x70, packetId)
                readDelivery(subscriber.readPacket(), payload, duplicate = false)
            }

            val committedId = publish(111, "committed-first")
            val untouchedId = publish(112, "untouched-second")
            assertNotEquals(committedId, untouchedId)
            val responseLost = AtomicBoolean(false)
            doAnswer { invocation ->
                val result = invocation.callRealMethod()
                if (responseLost.compareAndSet(false, true)) {
                    throw IllegalStateException("PUBREC committed but its storage response was lost")
                }
                result
            }.whenever(sessions).saveInflight(eq(previousOwner), eq(InflightDirection.OUTBOUND),
                argThat { messageId == committedId && status == InflightStatus.WAITING_FOR_PUBCOMP })
            runInterruptible(Dispatchers.IO) {
                // A was received before B, so its first PUBREC follows the legal receive order.
                subscriber.writePacket(0x50, encode { writeShort(committedId) })
                assertEquals(-1, subscriber.getInputStream().read(),
                    "A lost storage response must close the real transport before publishing a release")
                subscriber.close()
            }
            assertTrue(responseLost.get(), "The PUBREC must physically commit before its response is lost")
            awaitDisconnection(previousOwner)

            val replacement = connect(clientId, 5)
            assertTrue(replacement.second)
            val currentOwner = owner(clientId)
            assertEquals(previousOwner.sessionId, currentOwner.sessionId)
            val restored = runInterruptible(Dispatchers.IO) {
                sessions.snapshot(currentOwner).outbound.associateBy { it.messageId }
            }
            assertEquals(setOf(committedId, untouchedId), restored.keys)
            assertEquals(InflightStatus.WAITING_FOR_PUBCOMP, restored.getValue(committedId).status,
                "Disconnect flushing must preserve the committed PUBREC despite the lost response")
            assertEquals(InflightStatus.WAITING_FOR_PUBREC, restored.getValue(untouchedId).status)
            runInterruptible(Dispatchers.IO) {
                val releases = mutableSetOf<Int>()
                val publications = mutableSetOf<Int>()
                repeat(2) {
                    val replay = replacement.first.readPacket()
                    if (replay.first == 0x62) {
                        readRelease(replay, committedId)
                        assertTrue(releases.add(committedId), "The committed exchange must replay PUBREL only once")
                    } else {
                        val packetId = readDelivery(replay, "untouched-second", duplicate = true)
                        assertEquals(untouchedId, packetId, "Only the untouched PUBLISH may be retransmitted")
                        assertTrue(publications.add(packetId))
                    }
                }
                assertEquals(setOf(committedId), releases)
                assertEquals(setOf(untouchedId), publications)
                replacement.first.writePacket(0xC0, byteArrayOf())
                val ping = replacement.first.readPacket()
                assertEquals(0xD0, ping.first, "A committed PUBREC must never replay its original PUBLISH")
                assertEquals(0, ping.second.size)
                replacement.first.writePacket(0x70, encode { writeShort(committedId) })
                replacement.first.writePacket(0x50, encode { writeShort(untouchedId) })
                readRelease(replacement.first.readPacket(), untouchedId)
                replacement.first.writePacket(0x70, encode { writeShort(untouchedId) })
            }
            withTimeout(5_000) {
                while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() }) delay(10)
            }
        }

    @ParameterizedTest
    @ValueSource(ints = [1, 2])
    fun `MQTT5 disconnect cannot resurrect an ordinary terminal acknowledgement after its committed response is lost`(qos: Int) =
        withBroker(spyOwnedStorage = true) {
            val topic = "ack/ordinary-terminal-lost-response"
            val clientId = "ordinary-terminal-lost-response-subscriber"
            val subscriber = connect(clientId, 5).first
            val previousOwner = owner(clientId)
            val sessions = storage.ownedSessionStorage

            suspend fun publishOrdinary(peer: Socket, payload: String): Int {
                val runtime = requireNotNull(Application.clientManager.getClient(clientId))
                val packetId = withTimeout(5_000) {
                    runtime.publishMessageFuture(JsonPublishMessage(121, qos, false, false, topic,
                        payload.toByteArray(Charsets.UTF_8)).toMqttPublishMessage(), MqttQoS.valueOf(qos)).coAwait()
                }
                runInterruptible(Dispatchers.IO) {
                    val delivery = peer.readPacket()
                    assertEquals(0x30 or (qos shl 1), delivery.first, "An ordinary first delivery must use DUP=0")
                    val body = DataInputStream(delivery.second.inputStream())
                    assertEquals(topic, body.readUTF())
                    assertEquals(packetId, body.readUnsignedShort())
                    assertEquals(0, body.readUnsignedByte())
                    assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
                }
                return packetId
            }
            fun readRelease(peer: Socket, packetId: Int) {
                val release = peer.readPacket()
                assertEquals(0x62, release.first)
                val body = DataInputStream(release.second.inputStream())
                assertEquals(packetId, body.readUnsignedShort())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                if (body.available() > 0) assertEquals(0, body.readUnsignedByte())
                assertEquals(0, body.available())
            }
            fun pingWithoutDelivery(peer: Socket) {
                peer.writePacket(0xC0, byteArrayOf())
                val ping = peer.readPacket()
                assertEquals(0xD0, ping.first, "A committed terminal ACK must leave no PUBLISH or PUBREL to replay")
                assertEquals(0, ping.second.size)
            }

            val packetId = publishOrdinary(subscriber, "ordinary-before-lost-response")
            val accepted = runInterruptible(Dispatchers.IO) { sessions.snapshot(previousOwner).outbound.single() }
            assertEquals(packetId, accepted.messageId)
            assertTrue(accepted.deliveryIdentity == null, "This must exercise ordinary delivery without a durable publication identity")
            if (qos == 2) runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0x50, encode { writeShort(packetId) })
                readRelease(subscriber, packetId)
            }
            val responseLost = AtomicBoolean(false)
            doAnswer { invocation ->
                val result = invocation.callRealMethod()
                if (responseLost.compareAndSet(false, true)) {
                    throw IllegalStateException("Terminal acknowledgement committed but its storage response was lost")
                }
                result
            }.whenever(sessions).removeInflight(eq(previousOwner), eq(InflightDirection.OUTBOUND), eq(packetId))
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(if (qos == 1) 0x40 else 0x70, encode { writeShort(packetId) })
                assertEquals(-1, subscriber.getInputStream().read(),
                    "The lost terminal ACK response must close the actual transport")
                subscriber.close()
            }
            assertTrue(responseLost.get(), "The terminal ACK must physically remove its record before the response is lost")
            awaitDisconnection(previousOwner)

            val replacement = connect(clientId, 5)
            assertTrue(replacement.second)
            val currentOwner = owner(clientId)
            assertEquals(previousOwner.sessionId, currentOwner.sessionId)
            assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() },
                "Disconnect must not recreate the ordinary exchange removed by the committed terminal ACK")
            runInterruptible(Dispatchers.IO) { pingWithoutDelivery(replacement.first) }

            val healthyId = publishOrdinary(replacement.first, "healthy-after-lost-response")
            runInterruptible(Dispatchers.IO) {
                if (qos == 2) {
                    replacement.first.writePacket(0x50, encode { writeShort(healthyId) })
                    readRelease(replacement.first, healthyId)
                }
                replacement.first.writePacket(if (qos == 1) 0x40 else 0x70, encode { writeShort(healthyId) })
            }
            withTimeout(5_000) {
                while (!runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() }) delay(10)
            }
            runInterruptible(Dispatchers.IO) { pingWithoutDelivery(replacement.first) }
        }

    @Test
    fun `failed second outbound acknowledgement preserves the committed prefix and replays the untouched suffix`() =
        assertInterruptedAcknowledgementsReplay(cancelDuringFirstAcknowledgement = false)

    @Test
    fun `cancelling outbound acknowledgements commits the physical current ID and replays the untouched suffix`() =
        assertInterruptedAcknowledgementsReplay(cancelDuringFirstAcknowledgement = true)

    private fun assertInterruptedAcknowledgementsReplay(cancelDuringFirstAcknowledgement: Boolean) =
        withBroker(spyOwnedStorage = true) {
            val topic = "ack/failure/value"
            val clientId = "ack-failure-subscriber"
            val subscriber = connect(clientId, 4).first
            subscribe(subscriber, topic, 4, qos = 2)
            val previousOwner = owner(clientId)
            val publisher = connect("ack-failure-publisher", 4, clean = true).first
            val acknowledged = publishToSubscriber(publisher, subscriber, topic, 1, 101, "acknowledged")
            val failed = publishToSubscriber(publisher, subscriber, topic, 2, 102, "failed")
            val untouched = publishToSubscriber(publisher, subscriber, topic, 2, 103, "untouched")
            runInterruptible(Dispatchers.IO) {
                subscriber.writePacket(0x50, encode { writeShort(untouched) })
                subscriber.readAcknowledgement(0x62, untouched)
            }

            val holdEntered = CountDownLatch(1)
            val releaseHold = CountDownLatch(1)
            val commitEntered = CountDownLatch(1)
            val releaseCommit = CountDownLatch(1)
            val failedOnce = AtomicBoolean(false)
            val sessions = storage.ownedSessionStorage
            doAnswer { invocation ->
                if (invocation.getArgument<List<SubscriptionRecord>>(1).any { it.topicFilter == "ack/failure/hold" }) {
                    holdEntered.countDown()
                    check(releaseHold.await(10, TimeUnit.SECONDS)) { "The test did not release the actor hold" }
                }
                invocation.callRealMethod()
            }.whenever(sessions).subscribe(eq(previousOwner), any())
            if (cancelDuringFirstAcknowledgement) {
                doAnswer { invocation ->
                    commitEntered.countDown()
                    check(releaseCommit.await(10, TimeUnit.SECONDS)) { "The test did not release the physical ACK commit" }
                    invocation.callRealMethod()
                }.whenever(sessions).removeInflight(eq(previousOwner), eq(InflightDirection.OUTBOUND), eq(acknowledged))
            } else {
                doAnswer { invocation ->
                    if (failedOnce.compareAndSet(false, true)) throw IllegalStateException("Second acknowledgement storage failed")
                    invocation.callRealMethod()
                }.whenever(sessions).saveInflight(eq(previousOwner), eq(InflightDirection.OUTBOUND),
                    argThat { messageId == failed && status == InflightStatus.WAITING_FOR_PUBCOMP })
            }
            try {
                runInterruptible(Dispatchers.IO) {
                    subscriber.getOutputStream().write(subscriptionPacket(8, "ack/failure/hold"))
                    subscriber.getOutputStream().flush()
                    assertTrue(holdEntered.await(5, TimeUnit.SECONDS))
                    subscriber.getOutputStream().write(encode {
                        write(packet(0x40, encode { writeShort(acknowledged) }))
                        write(packet(0x50, encode { writeShort(failed) }))
                        write(packet(0x70, encode { writeShort(untouched) }))
                        write(packet(0xC0, byteArrayOf()))
                    })
                    subscriber.getOutputStream().flush()
                    assertEquals(0xD0, subscriber.readPacket().first, "The ACK burst must enter before releasing the actor")
                }
                releaseHold.countDown()
                if (cancelDuringFirstAcknowledgement) {
                    assertTrue(runInterruptible(Dispatchers.IO) { commitEntered.await(5, TimeUnit.SECONDS) },
                        "The first ACK must enter its physical storage operation before cancellation")
                    requireNotNull(Application.clientManager.getClient(clientId)).clientScope.cancel()
                    releaseCommit.countDown()
                }
                runInterruptible(Dispatchers.IO) {
                    subscriber.readSubAck(8)
                    assertEquals(-1, subscriber.getInputStream().read(), "The failed acknowledgement must close its transport")
                    subscriber.close()
                }
                if (!cancelDuringFirstAcknowledgement) {
                    assertTrue(failedOnce.get(), "The second acknowledgement must reach the real owned storage seam")
                }
            } finally {
                releaseHold.countDown()
                releaseCommit.countDown()
            }
            awaitDisconnection(previousOwner)

            val replacement = connect(clientId, 4)
            assertTrue(replacement.second)
            val currentOwner = owner(clientId)
            val restored = runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.associateBy { it.messageId } }
            assertEquals(setOf(failed, untouched), restored.keys,
                "Only the committed ACK prefix may disappear; the failing ID and following ACK must remain")
            assertEquals(InflightStatus.WAITING_FOR_PUBREC, restored.getValue(failed).status)
            assertEquals(InflightStatus.WAITING_FOR_PUBCOMP, restored.getValue(untouched).status)
            runInterruptible(Dispatchers.IO) {
                val replayed = mutableSetOf<Int>()
                repeat(2) {
                    val replay = replacement.first.readPacket()
                    when (replay.first) {
                        0x3C -> replayed += readPublication(replay, topic, "failed", 0x3C).also {
                            assertEquals(failed, it, "DUP PUBLISH must retain its original packet identifier")
                        }
                        0x62 -> replayed += DataInputStream(replay.second.inputStream()).readUnsignedShort().also {
                            assertEquals(untouched, it, "The untouched PUBCOMP must leave a recoverable PUBREL")
                        }
                        else -> error("Unexpected replay packet: ${replay.first}")
                    }
                }
                assertEquals(setOf(failed, untouched), replayed)
                replacement.first.writePacket(0x50, encode { writeShort(failed) })
                replacement.first.readAcknowledgement(0x62, failed)
                replacement.first.writePacket(0x70, encode { writeShort(failed) })
                replacement.first.writePacket(0x70, encode { writeShort(untouched) })
            }
            subscribe(replacement.first, "ack/failure/finished", 4)
            assertTrue(runInterruptible(Dispatchers.IO) { sessions.snapshot(currentOwner).outbound.isEmpty() })
        }

    @Test
    fun `unique disconnected subscribers release local routes while persistent subscriptions remain stored`() = withBroker {
        val baseline = tree.getTreeStatistics()
        repeat(8) { index ->
            val clientId = "retired-subscriber-$index"
            val filter = "churn/device-$index/#"
            val peer = connect(clientId, 5).first
            subscribe(peer, filter, 5)
            assertEquals(baseline.subscriberCount + 1, tree.getTreeStatistics().subscriberCount)
            val previousOwner = owner(clientId)

            disconnect(peer, previousOwner)

            assertEquals(baseline, tree.getTreeStatistics(),
                "A closed connection's unique filter must not accumulate in the local routing tree")
            val stored = runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.currentSubscriptions(clientId = clientId, onlineOnly = false)
            }
            assertEquals(listOf(filter), stored.map { it.topicFilter },
                "Retiring a connection route must preserve its durable persistent subscription")
        }
    }

    private class ConnectEntryProbe(private val enteredConnect: AtomicInteger) : StepHandler<ConnectMessage>() {
        override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
            enteredConnect.incrementAndGet()
            next()
        }
    }

    private class ConnectCompletionProbe(
        private val clientId: String,
        private val prepared: CompletableDeferred<Unit>
    ) : StepHandler<ConnectMessage>() {
        override suspend fun handle(context: ChainContext<ConnectMessage>, next: suspend () -> Unit) {
            next()
            if (context.message.endpoint.clientIdentifier() == clientId) prepared.complete(Unit)
        }
    }

    private class Broker(
        val port: Int,
        val storage: IgniteStorageManager,
        val tree: SubscriptionTreeManager,
        val eventBus: EventBus
    ) {
        val peers = mutableListOf<Socket>()

        suspend fun owner(clientId: String): SessionOwner = runInterruptible(Dispatchers.IO) {
            requireNotNull(storage.ownedSessionStorage.getClient(clientId)?.sessionOwner)
        }

        suspend fun connect(clientId: String, protocol: Int, clean: Boolean = false, keepAliveSeconds: Int = 30,
            willTopic: String? = null, willPayload: String = "", willRetain: Boolean = false,
            receiveMaximum: Int? = null, expectedTopicAliasMaximum: Int? = null,
            expectedMaximumPacketSize: Int? = null, maximumPacketSize: Int? = null,
            willProperties: ByteArray = byteArrayOf(),
            sessionExpirySeconds: Int = if (clean) 0 else 60): Pair<Socket, Boolean> {
            val prepared = CompletableDeferred<Unit>()
            val ready = ConnectCompletionProbe(clientId, prepared)
            val registry = Application.handlerRegistry
            registry.register(MessageType.CONNECT, ready, HandlerPosition.LAST)
            try {
                val connected = runInterruptible(Dispatchers.IO) {
                    val peer = Socket("127.0.0.1", port).apply { soTimeout = 5_000 }
                    peers.add(peer)
                    peer.writePacket(0x10, encode {
                        writeUTF("MQTT")
                        writeByte(protocol)
                        writeByte((if (clean) 2 else 0) or
                            (if (willTopic != null) 0x0C or (if (willRetain) 0x20 else 0) else 0))
                        writeShort(keepAliveSeconds)
                        if (protocol == 5) {
                            val properties = encode {
                                writeByte(0x11)
                                writeInt(sessionExpirySeconds)
                                receiveMaximum?.let {
                                    writeByte(0x21)
                                    writeShort(it)
                                }
                                maximumPacketSize?.let {
                                    writeByte(0x27)
                                    writeInt(it)
                                }
                            }
                            writeVariableInteger(properties.size)
                            write(properties)
                        }
                        writeUTF(clientId)
                        if (willTopic != null) {
                            if (protocol == 5) {
                                writeVariableInteger(willProperties.size)
                                write(willProperties)
                            }
                            writeUTF(willTopic)
                            val bytes = willPayload.toByteArray(Charsets.UTF_8)
                            writeShort(bytes.size)
                            write(bytes)
                        }
                    })
                    val connack = peer.readPacket()
                    assertEquals(0x20, connack.first)
                    assertEquals(0, connack.second[1].toInt(), "The full broker must accept CONNECT")
                    if (expectedTopicAliasMaximum != null || expectedMaximumPacketSize != null) {
                        assertConnackLimits(connack.second, expectedTopicAliasMaximum, expectedMaximumPacketSize)
                    }
                    peer to (connack.second[0].toInt() and 1 == 1)
                }
                // CONNACK precedes the online metadata write. Finish it before changing
                // an active storage spy's answers, which Mockito shares across threads.
                withTimeout(5_000) { prepared.await() }
                return connected
            } finally {
                registry.unregister(MessageType.CONNECT, ready)
            }
        }

        suspend fun subscribe(peer: Socket, filter: String, protocol: Int, qos: Int = 1) = runInterruptible(Dispatchers.IO) {
            peer.writePacket(0x82, encode {
                writeShort(7)
                if (protocol == 5) {
                    writeByte(2)
                    writeByte(0x0B)
                    writeByte(17)
                }
                writeUTF(filter)
                writeByte(qos)
            })
            val suback = peer.readPacket()
            assertEquals(0x90, suback.first)
            assertEquals(qos, suback.second.last().toInt(), "The full broker must grant QoS $qos")
        }

        suspend fun publishToSubscriber(publisher: Socket, subscriber: Socket, topic: String,
            qos: Int, packetId: Int, payload: String): Int = runInterruptible(Dispatchers.IO) {
            publisher.writePacket(0x30 or (qos shl 1), encode {
                writeUTF(topic)
                writeShort(packetId)
                write(payload.toByteArray(Charsets.UTF_8))
            })
            if (qos == 1) publisher.readAcknowledgement(0x40, packetId)
            else {
                publisher.readAcknowledgement(0x50, packetId)
                publisher.writePacket(0x62, encode { writeShort(packetId) })
                publisher.readAcknowledgement(0x70, packetId)
            }
            readPublication(subscriber.readPacket(), topic, payload, 0x30 or (qos shl 1))
        }

        suspend fun disconnect(peer: Socket, owner: SessionOwner, body: ByteArray = byteArrayOf()) {
            runInterruptible(Dispatchers.IO) {
                peer.writePacket(0xE0, body)
                assertEquals(-1, peer.getInputStream().read(), "The broker must close the real transport")
                peer.close()
            }
            awaitDisconnection(owner)
        }

        suspend fun awaitDisconnection(owner: SessionOwner) {
            withTimeout(5_000) {
                while (!runInterruptible(Dispatchers.IO) { storage.ownedSessionStorage.hasCompletedDisconnection(owner) }) delay(10)
            }
        }
    }

    private fun withBroker(
        maxReceivePending: Int = 10,
        maxTopicAlias: Int? = null,
        maxMessageSize: Int? = null,
        maxClientIdLength: Int? = null,
        rateLimit: RateLimitConfig? = null,
        checkAuthorization: Boolean = false,
        spyOwnedStorage: Boolean = false,
        spyClientManager: Boolean = false,
        maxBlockingConcurrent: Int = 4,
        maxBlockingQueued: Int = 16,
        maxOutboundBytesPerSession: Long? = null,
        sharding: Boolean = false,
        test: suspend Broker.() -> Unit
    ) = runBlocking {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousKeys = runCatching { Application.shardKeyGenerator }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousCluster = Application.isCluster
        val previousSharding = Application.isSharding
        val previousMetrics = Application.metricsCollector
        Application.nodeId = NODE_ID
        val ignite = runInterruptible(Dispatchers.IO) { Ignition.start(igniteConfiguration()) }
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        vertx.eventBus().registerDefaultCodec(TransmissiblePublishMessage::class.java, TransmissiblePublishMessageCodec())
        var storage: IgniteStorageManager? = null
        var broker: Broker? = null
        var primary: Throwable? = null
        val deployments = mutableListOf<String>()
        val spies = mutableListOf<Any>()
        try {
            vertx.configureBlockingTasks(maxBlockingConcurrent, maxBlockingQueued)
            val activeStorage = runInterruptible(Dispatchers.IO) {
                val cacheConfig = JsonObject()
                maxOutboundBytesPerSession?.let { maximum ->
                    cacheConfig.put("ownedSessions", JsonObject().put("maxOutboundBytesPerSession", maximum))
                }
                val native = IgniteStorageManager(ignite, CacheConfigurations.fromJson(cacheConfig))
                if (spyOwnedStorage) {
                    val owned = spy(native.ownedSessionStorage).also { spies += it }
                    spy(native).also { manager ->
                        spies += manager
                        doReturn(owned).whenever(manager).ownedSessionStorage
                    }
                } else native
            }.also { storage = it }
            val port = freePort()
            val configJson = JsonObject().put("mqtt", JsonObject()
                .put("allowAnonymous", true).put("checkAuthorization", checkAuthorization).put("connectionTimeout", 10_000)
                .put("maxReceivePending", maxReceivePending)
                .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", port))
                .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", freePort())))
            maxTopicAlias?.let { configJson.getJsonObject("mqtt").put("maxTopicAlias", it) }
            maxMessageSize?.let { configJson.getJsonObject("mqtt").put("maxMessageSize", it) }
            maxClientIdLength?.let { configJson.getJsonObject("mqtt").put("maxClientIdLength", it) }
            rateLimit?.let {
                configJson.getJsonObject("mqtt").put("rateLimit", JsonObject()
                    .put("enabled", it.enabled).put("maxMessagesPerSecond", it.maxMessagesPerSecond)
                    .put("rejectThreshold", it.rejectThreshold))
            }
            if (sharding) {
                configJson.put("vertx", JsonObject().put("cluster", JsonObject()
                    .put("enabled", true).put("nodeId", NODE_ID).put("clusterMode", "sharding")))
            }
            val config = TaiyiConfig.fromJson(configJson)
            val tree = SubscriptionTreeManager(activeStorage)
            val manager = ClientManager(config.mqtt).let { base ->
                if (spyClientManager) spy(base).also { spies += it } else base
            }
            Application.config = config
            Application.storageManager = activeStorage
            Application.clientManager = manager
            Application.subTreeManager = tree
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.nodeId = NODE_ID
            Application.isCluster = sharding
            Application.isSharding = sharding
            Application.metricsCollector = null
            withTimeout(15_000) {
                deployments += vertx.deployVerticle(SessionMaintainVerticle(manager, activeStorage, NODE_ID)).coAwait()
                if (sharding) {
                    val cluster = object : ClusterEventListener {
                        override fun start(
                            coroutineScope: CoroutineScope,
                            onNodeJoined: suspend (ClusterNodeIdentity) -> Unit,
                            onNodeLeft: suspend (ClusterNodeIdentity) -> Unit
                        ) = Unit

                        override suspend fun stop() = Unit
                        override fun getCurrentNodeId() = NODE_ID
                        override fun getClusterNodes() = setOf(NODE_ID)
                    }
                    deployments += vertx.deployVerticle(SubscriptionShardingVerticle(cluster)).coAwait()
                }
                deployments += vertx.deployVerticle(ConnectionVerticle()).coAwait()
            }
            Broker(port, activeStorage, tree, vertx.eventBus()).also { broker = it }.test()
        } catch (failure: Throwable) {
            primary = failure
            throw failure
        } finally {
            try {
                withContext(NonCancellable) {
                    val failures = mutableListOf<Throwable>()
                    suspend fun finish(action: suspend () -> Unit) {
                        runCatching { withTimeout(20_000) { action() } }.onFailure { failures += it }
                    }
                    broker?.peers?.forEach { peer -> finish { runInterruptible(Dispatchers.IO) { peer.close() } } }
                    deployments.asReversed().forEach { id -> finish { vertx.undeploy(id).coAwait() } }
                    finish { vertx.close().coAwait() }
                    finish { runInterruptible(Dispatchers.IO) { storage?.shutdown() ?: ignite.close() } }
                    spies.asReversed().forEach { mock -> finish { Mockito.framework().clearInlineMock(mock) } }
                    if (failures.isNotEmpty()) {
                        val failure = primary
                        if (failure != null) failures.forEach { if (it !== failure) failure.addSuppressed(it) }
                        else throw IllegalStateException("Failed to close owned-session broker fixture", failures.first())
                    }
                }
            } finally {
                previousConfig?.let { Application.config = it }
                previousStorage?.let { Application.storageManager = it }
                previousManager?.let { Application.clientManager = it }
                previousTree?.let { Application.subTreeManager = it }
                previousHandlers?.let { Application.handlerRegistry = it }
                previousKeys?.let { Application.shardKeyGenerator = it }
                previousNode?.let { Application.nodeId = it }
                Application.isCluster = previousCluster
                Application.isSharding = previousSharding
                Application.metricsCollector = previousMetrics
            }
        }
    }

    private fun igniteConfiguration() = IgniteConfigurator.createConfiguration(JsonObject()
        .put("instanceName", "owned-reconnect-${UUID.randomUUID()}" )).apply {
        consistentId = NODE_ID
        localHost = "127.0.0.1"
        workDirectory = this@OwnedSessionReconnectProtocolTest.workDirectory.toString()
        gridLogger = Slf4jLogger()
        failureHandler = StopNodeFailureHandler()
        metricsLogFrequency = 0
        publicThreadPoolSize = 2
        systemThreadPoolSize = 2
        queryThreadPoolSize = 2
        stripedPoolSize = 2
        serviceThreadPoolSize = 2
        dataStreamerThreadPoolSize = 2
        asyncCallbackPoolSize = 2
        setUtilityCachePoolSize(2)
        managementThreadPoolSize = 2
        rebalanceThreadPoolSize = 1
        clientConnectorConfiguration = null
        connectorConfiguration = null
        discoverySpi = TcpDiscoverySpi().setLocalPort(freePort()).setLocalPortRange(0)
            .setIpFinder(TcpDiscoveryVmIpFinder(true))
        communicationSpi = TcpCommunicationSpi().setSelectorsCount(1).setLocalPort(freePort()).setLocalPortRange(0)
        dataStorageConfiguration = DataStorageConfiguration().setDefaultDataRegionConfiguration(
            DataRegionConfiguration().setInitialSize(32L * 1024 * 1024).setMaxSize(256L * 1024 * 1024))
    }

    private companion object {
        const val NODE_ID = "owned-reconnect-node"

        fun freePort(): Int = ServerSocket(0).use { it.localPort }

        fun encode(write: DataOutputStream.() -> Unit): ByteArray = ByteArrayOutputStream().also { bytes ->
            DataOutputStream(bytes).use(write)
        }.toByteArray()

        fun Socket.writePacket(header: Int, body: ByteArray) {
            getOutputStream().apply {
                write(packet(header, body))
                flush()
            }
        }

        fun packet(header: Int, body: ByteArray): ByteArray = encode {
            write(header)
            writeVariableInteger(body.size)
            write(body)
        }

        fun DataOutputStream.writeVariableInteger(value: Int) {
            var remaining = value
            do {
                var digit = remaining and 127
                remaining = remaining ushr 7
                if (remaining > 0) digit = digit or 128
                write(digit)
            } while (remaining > 0)
        }

        fun mqtt5ConnectPacket(clientId: String, properties: ByteArray, cleanStart: Boolean = false): ByteArray =
            packet(0x10, encode {
                writeUTF("MQTT")
                writeByte(5)
                writeByte(if (cleanStart) 2 else 0)
                writeShort(30)
                writeVariableInteger(properties.size)
                write(properties)
                writeUTF(clientId)
            })

        fun subscriptionPacket(packetId: Int, filter: String): ByteArray = packet(0x82, encode {
            writeShort(packetId)
            writeUTF(filter)
            writeByte(1)
        })

        fun mqtt5SubscribeBody(packetId: Int, filter: String, properties: ByteArray, options: Int = 1): ByteArray = encode {
            writeShort(packetId)
            writeVariableInteger(properties.size)
            write(properties)
            writeUTF(filter)
            writeByte(options)
        }

        fun mqtt5Qos1Or2PublishBody(packetId: Int, topic: String, properties: ByteArray, payload: String): ByteArray = encode {
            writeUTF(topic)
            writeShort(packetId)
            writeVariableInteger(properties.size)
            write(properties)
            write(payload.toByteArray(Charsets.UTF_8))
        }

        fun Socket.readAcknowledgement(header: Int, packetId: Int) {
            val acknowledgement = readPacket()
            assertEquals(header, acknowledgement.first)
            val body = DataInputStream(acknowledgement.second.inputStream())
            assertEquals(packetId, body.readUnsignedShort())
            assertEquals(0, body.available())
        }

        fun assertConnackLimits(connack: ByteArray, expectedTopicAliasMaximum: Int?, expectedMaximumPacketSize: Int?,
            expectedReceiveMaximum: Int? = null, expectAssignedClientIdentifier: Boolean = false) {
            val body = DataInputStream(connack.inputStream())
            body.skipNBytes(2)
            val properties = ByteArray(body.readVariableInteger()).also(body::readFully)
            val input = DataInputStream(properties.inputStream())
            var topicAliasMaximum = 0
            var maximumPacketSize: Int? = null
            var receiveMaximum: Int? = null
            var assignedClientIdentifier: String? = null
            while (input.available() > 0) {
                when (val identifier = input.readVariableInteger()) {
                    0x12 -> assignedClientIdentifier = input.readUTF()
                    0x21 -> receiveMaximum = input.readUnsignedShort()
                    0x22 -> topicAliasMaximum = input.readUnsignedShort()
                    0x27 -> maximumPacketSize = input.readInt()
                    else -> error("Unexpected CONNACK property $identifier")
                }
            }
            expectedTopicAliasMaximum?.let { assertEquals(it, topicAliasMaximum) }
            expectedMaximumPacketSize?.let { assertEquals(it, maximumPacketSize) }
            expectedReceiveMaximum?.let { assertEquals(it, receiveMaximum) }
            if (expectAssignedClientIdentifier) assertFalse(assignedClientIdentifier.isNullOrEmpty())
            else assertNull(assignedClientIdentifier)
        }

        fun publishAtBoundary(protocol: Int, packetId: Int, length: Int): ByteArray {
            val variableHeader = encode {
                writeUTF("packet-size/boundary")
                writeShort(packetId)
                if (protocol == 5) writeByte(0)
            }
            // Both boundary packets use a one-byte message type and two-byte Remaining Length.
            val payload = ByteArray(length - 3 - variableHeader.size)
            return packet(0x32, variableHeader + payload).also {
                assertEquals(length, it.size, "The fixture must send exactly the requested wire size")
            }
        }

        fun Socket.publishWithTopicAlias(header: Int, packetId: Int, topic: String, alias: Int, payload: String) {
            val properties = encode {
                writeByte(0x23)
                writeShort(alias)
                writeByte(0x03)
                writeUTF("text/plain")
                writeByte(0x26)
                writeUTF("source")
                writeUTF("alias-test")
                writeByte(0x26)
                writeUTF("source")
                writeUTF("repeated-user-property")
            }
            writePacket(header, encode {
                writeUTF(topic)
                writeShort(packetId)
                writeVariableInteger(properties.size)
                write(properties)
                write(payload.toByteArray(Charsets.UTF_8))
            })
        }

        fun Socket.readMqtt5Acknowledgement(header: Int, packetId: Int, reason: Int = 0) {
            val packet = readPacket()
            assertEquals(header, packet.first)
            val body = DataInputStream(packet.second.inputStream())
            assertEquals(packetId, body.readUnsignedShort())
            val actualReason = if (body.available() > 0) body.readUnsignedByte() else 0
            assertEquals(reason, actualReason)
        }

        fun Socket.readTopicAliasDelivery(topic: String, payload: String) {
            val packet = readPacket()
            assertEquals(0x32, packet.first)
            val body = DataInputStream(packet.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            val properties = ByteArray(body.readVariableInteger()).also(body::readFully)
            val input = DataInputStream(properties.inputStream())
            var contentType: String? = null
            var subscriptionId: Int? = null
            val userProperties = mutableListOf<Pair<String, String>>()
            while (input.available() > 0) {
                when (val identifier = input.readVariableInteger()) {
                    0x03 -> contentType = input.readUTF()
                    0x0B -> subscriptionId = input.readVariableInteger()
                    0x26 -> userProperties += input.readUTF() to input.readUTF()
                    else -> error("Unexpected downstream PUBLISH property $identifier")
                }
            }
            assertEquals("text/plain", contentType)
            assertEquals(17, subscriptionId)
            assertEquals(listOf("source" to "alias-test", "source" to "repeated-user-property"), userProperties)
            assertEquals(payload, body.readAllBytes().decodeToString())
            writePacket(0x40, encode { writeShort(packetId) })
        }

        fun Socket.readMqtt5Disconnect(reason: Int) {
            val packet = readPacket()
            assertEquals(0xE0, packet.first)
            assertEquals(reason, packet.second.first().toInt() and 0xFF)
            assertEquals(-1, getInputStream().read(), "The broker must close the connection after DISCONNECT")
        }

        fun Socket.readSubAck(packetId: Int) {
            val acknowledgement = readPacket()
            assertEquals(0x90, acknowledgement.first)
            val body = DataInputStream(acknowledgement.second.inputStream())
            assertEquals(packetId, body.readUnsignedShort())
            assertEquals(1, body.readUnsignedByte())
            assertEquals(0, body.available())
        }

        fun Socket.subscribeWithoutRetainedReplay(packetId: Int, topicFilter: String) {
            writePacket(0x82, encode {
                writeShort(packetId)
                writeByte(0)
                writeUTF(topicFilter)
                writeByte(0x21)
            })
            readMqtt5SubAck(packetId, 1)
        }

        fun Socket.readMqtt5SubAck(packetId: Int, vararg reasonCodes: Int) {
            val (header, bytes) = readPacket()
            assertEquals(0x90, header)
            val body = DataInputStream(bytes.inputStream())
            assertEquals(packetId, body.readUnsignedShort())
            body.skipNBytes(body.readVariableInteger().toLong())
            assertEquals(reasonCodes.toList(), body.readAllBytes().map { it.toInt() and 0xFF })
        }

        fun readPublication(packet: Pair<Int, ByteArray>, topic: String, payload: String, header: Int): Int {
            assertEquals(header, packet.first)
            val body = DataInputStream(packet.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            assertEquals(payload, String(body.readAllBytes(), Charsets.UTF_8))
            return packetId
        }

        fun readMqtt5Publication(packet: Pair<Int, ByteArray>, topic: String, payload: String, header: Int): Int {
            assertEquals(header, packet.first)
            val body = DataInputStream(packet.second.inputStream())
            assertEquals(topic, body.readUTF())
            val packetId = body.readUnsignedShort()
            body.skipNBytes(body.readVariableInteger().toLong())
            assertEquals(payload, body.readAllBytes().decodeToString())
            return packetId
        }

        fun Socket.readPacket(): Pair<Int, ByteArray> {
            val input = DataInputStream(getInputStream())
            val header = input.readUnsignedByte()
            return header to ByteArray(input.readVariableInteger()).also(input::readFully)
        }

        fun DataInputStream.readVariableInteger(): Int {
            var remaining = 0
            var multiplier = 1
            var digit: Int
            do {
                check(multiplier <= 128 * 128 * 128) { "Invalid MQTT variable length" }
                digit = readUnsignedByte()
                remaining += (digit and 127) * multiplier
                multiplier *= 128
            } while (digit and 128 != 0)
            return remaining
        }
    }
}
