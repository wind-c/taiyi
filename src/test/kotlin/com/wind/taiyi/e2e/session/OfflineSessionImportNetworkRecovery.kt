package com.wind.taiyi.e2e.session

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ConnectedSession
import com.wind.taiyi.storage.OfflineSessionImport
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionConnectClaim
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionSnapshot
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketTimeoutException

/** Real production CONNECT/replay after disk recovery, without starting the application's main method. */
internal object OfflineSessionImportNetworkRecovery {
    fun verify(ignite: Ignite, request: OfflineSessionImport): JsonObject = runBlocking {
        val nodeId = ignite.cluster().localNode().consistentId().toString()
        val native = IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject()))
        val owned = native.ownedSessionStorage as IgniteOwnedSessionStorage
        val receipt = owned.verifyOfflineSessionImport(request)
        val activated = CompletableDeferred<SessionOwner>()
        val observed = object : OwnedSessionStorage by owned {
            override fun activate(claim: SessionConnectClaim): ConnectedSession = owned.activate(claim).also { connected ->
                if (claim.request.clientId == request.client.id) {
                    assertTrue(connected.sessionPresent)
                    assertEquals(request.client.id, connected.owner.clientId)
                    assertEquals(request.sessionId, connected.owner.sessionId)
                    assertEquals(1L, connected.owner.epoch)
                    assertEquals(nodeId, connected.owner.nodeId)
                    assertEquals(ignite.cluster().localNode().id(), connected.owner.nodeBootId)
                    assertEquals(claim.request.connectionId, connected.owner.connectionId)
                    assertTrue(connected.owner.connectionId.isNotBlank())
                    assertRestoredSnapshot(request, connected.snapshot)
                    check(activated.complete(connected.owner)) { "The imported client activated more than once" }
                }
            }
        }
        val storage = object : StorageManager by native {
            override val ownedSessionStorage: OwnedSessionStorage = observed
        }
        val port = freePort()
        val config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject()
            .put("allowAnonymous", true).put("checkAuthorization", false).put("connectionTimeout", 10_000)
            .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", port))
            .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", freePort()))))
        val manager = ClientManager(config.mqtt)
        Application.config = config
        Application.nodeId = nodeId
        Application.storageManager = storage
        Application.clientManager = manager
        Application.subTreeManager = SubscriptionTreeManager(storage)
        Application.handlerRegistry = HandlerRegistry()
        Application.shardKeyGenerator = ShardingKeyGenerator()
        Application.isCluster = false
        Application.isSharding = false
        Application.metricsCollector = null
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val deployments = mutableListOf<String>()
        val peers = mutableListOf<Socket>()
        var primary: Throwable? = null
        try {
            vertx.configureBlockingTasks(4, 16)
            withTimeout(15_000) {
                deployments += vertx.deployVerticle(SessionMaintainVerticle(manager, storage, nodeId)).coAwait()
                deployments += vertx.deployVerticle(ConnectionVerticle()).coAwait()
            }
            val client = runInterruptible(Dispatchers.IO) { connect(port, request.client.id, false, peers) }
            val owner = withTimeout(10_000) { activated.await() }
            runInterruptible(Dispatchers.IO) {
                val expectedPublishes = request.outbound.filter { it.status == InflightStatus.WAITING_FOR_PUBACK }
                    .associateBy { it.messageId }.toMutableMap()
                val expectedReleases = request.outbound.filter { it.status == InflightStatus.WAITING_FOR_PUBCOMP }
                    .map { it.messageId }.toMutableSet()
                repeat(request.outbound.size) {
                    val packet = client.readPacket()
                    if (packet.header ushr 4 == 3) {
                        val publication = packet.publication()
                        val expected = requireNotNull(expectedPublishes.remove(publication.packetId))
                        assertEquals(0x38 or (expected.effectiveQos.value() shl 1) or
                            if (expected.message.isRetain) 1 else 0, packet.header)
                        assertEquals(expected.actualTopic, publication.topic)
                        assertArrayEquals(expected.message.payload().bytes, publication.payload)
                        assertEquals(contentType(expected), publication.contentType)
                        client.writePacket(0x40, encode { writeShort(publication.packetId) })
                    } else {
                        assertEquals(0x62, packet.header)
                        val packetId = DataInputStream(packet.body.inputStream()).readUnsignedShort()
                        assertTrue(expectedReleases.remove(packetId), "Unexpected recovered PUBREL $packetId")
                        client.writePacket(0x70, encode { writeShort(packetId) })
                    }
                }
                assertTrue(expectedPublishes.isEmpty() && expectedReleases.isEmpty())
                client.writePacket(0xC0, byteArrayOf())
                assertEquals(0xD0, client.readPacket().header)

                // Legacy imports have no inbound exchange identity. Start a fresh exchange through
                // the actual protocol after recovery, independently of the outbound replay above.
                val inbound = InflightMessage(7, MqttPublishMessage.create(7, MqttQoS.EXACTLY_ONCE, false, false,
                    "process/incoming/separate", Buffer.buffer(byteArrayOf(0, 7, -1)), MqttProperties().apply {
                        add(MqttProperties.StringProperty(MqttProperties.MqttPropertyType.CONTENT_TYPE.value(), "application/octet-stream"))
                    }), MqttQoS.EXACTLY_ONCE, "process/incoming/separate")
                val observer = connect(port, "wal-recovery-observer", true, peers)
                observer.writePacket(0x82, encode {
                    writeShort(31)
                    writeByte(0)
                    writeUTF(inbound.actualTopic)
                    writeByte(1)
                })
                val suback = observer.readPacket()
                assertEquals(0x90, suback.header)
                assertEquals(1, suback.body.last().toInt())
                client.writePacket(0x34, encode {
                    writeUTF(inbound.actualTopic)
                    writeShort(inbound.messageId)
                    val properties = encode { writeByte(3); writeUTF("application/octet-stream") }
                    writeByte(properties.size)
                    write(properties)
                    write(inbound.message.payload().bytes)
                })
                val received = client.readPacket()
                assertEquals(0x50, received.header)
                assertEquals(inbound.messageId, DataInputStream(received.body.inputStream()).readUnsignedShort())
                repeat(2) { attempt ->
                    client.writePacket(0x62, encode { writeShort(inbound.messageId) })
                    val completion = client.readPacket()
                    assertEquals(0x70, completion.header)
                    assertEquals(inbound.messageId, DataInputStream(completion.body.inputStream()).readUnsignedShort())
                    val reason = if (completion.body.size == 2) 0 else completion.body[2].toInt() and 0xFF
                    if (attempt == 0) assertEquals(0, reason, "A fresh inbound exchange after recovery must complete successfully")
                    else assertTrue(reason == 0 || reason == 0x92, "Unexpected duplicate PUBREL reason $reason")
                    if (attempt == 0) {
                        val publication = observer.readPacket().publication()
                        assertEquals(inbound.actualTopic, publication.topic)
                        assertArrayEquals(inbound.message.payload().bytes, publication.payload)
                        assertEquals(contentType(inbound), publication.contentType)
                        observer.writePacket(0x40, encode { writeShort(publication.packetId) })
                    }
                }
                observer.soTimeout = 200
                assertThrows(SocketTimeoutException::class.java) { observer.getInputStream().read() }
                observer.soTimeout = 10_000

                // No SUBSCRIBE is sent by the recovered client. Its imported filter must route this publication.
                val publisher = connect(port, "wal-recovery-publisher", true, peers)
                val expected = request.outbound.first { it.status == InflightStatus.WAITING_FOR_PUBACK }
                val payload = byteArrayOf(87, 65, 76, 0, -1, 42)
                publisher.writePacket(0x32, encode {
                    writeUTF(expected.actualTopic)
                    writeShort(41)
                    writeByte(0)
                    write(payload)
                })
                val puback = publisher.readPacket()
                assertEquals(0x40, puback.header)
                assertEquals(41, DataInputStream(puback.body.inputStream()).readUnsignedShort())
                val delivery = client.readPacket().publication()
                assertEquals(expected.actualTopic, delivery.topic)
                assertArrayEquals(payload, delivery.payload)
                assertEquals(17, delivery.subscriptionIdentifier)
                client.writePacket(0x40, encode { writeShort(delivery.packetId) })
                client.writePacket(0xC0, byteArrayOf())
                assertEquals(0xD0, client.readPacket().header)
            }
            // PINGRESP is native protocol liveness, not an actor/storage acknowledgement barrier.
            val before = withTimeout(10_000) {
                var snapshot = runInterruptible(Dispatchers.IO) { owned.snapshot(owner) }
                while (snapshot.outbound.isNotEmpty()) {
                    delay(10)
                    snapshot = runInterruptible(Dispatchers.IO) { owned.snapshot(owner) }
                }
                snapshot
            }
            runInterruptible(Dispatchers.IO) {
                assertEquals(receipt, owned.importOfflineSession(request))
                val after = owned.snapshot(owner)
                assertEquals(before.owner, after.owner)
                assertEquals(before.online, after.online)
                assertEquals(before.subscriptions, after.subscriptions)
                assertEquals(before.receipts, after.receipts)
                assertMessages(before.outbound, after.outbound)
            }
            JsonObject().put("realConnect", true).put("sessionPresent", true).put("sessionId", owner.sessionId)
                .put("replayedPublish", true).put("replayedPubrel", true).put("inboundPubcomp", true)
                .put("inboundDeliveredOnce", true).put("subscriptionDelivery", true).put("activeRetryPreserved", true)
        } catch (failure: Throwable) {
            primary = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                suspend fun finish(action: suspend () -> Unit) {
                    runCatching { withTimeout(20_000) { action() } }.onFailure { failures += it }
                }
                peers.forEach { peer -> finish { runInterruptible(Dispatchers.IO) { peer.close() } } }
                deployments.asReversed().forEach { id -> finish { vertx.undeploy(id).coAwait() } }
                finish { vertx.close().coAwait() }
                finish { runInterruptible(Dispatchers.IO) { native.stopAsyncListeners() } }
                if (failures.isNotEmpty()) {
                    val failure = primary
                    if (failure != null) failures.forEach { if (it !== failure) failure.addSuppressed(it) }
                    else throw IllegalStateException("Recovered broker cleanup failed", failures.first()).also {
                        failures.drop(1).forEach(it::addSuppressed)
                    }
                }
            }
        }
    }

    private fun assertRestoredSnapshot(request: OfflineSessionImport, snapshot: SessionSnapshot) {
        assertTrue(snapshot.online)
        val expected = request.subscriptions.map { it.copy(
            id = SubscriptionRecord.generateId(request.client.id, it.topicFilter),
            nodeId = snapshot.owner.nodeId, sessionOwner = snapshot.owner
        ) }.sortedBy { it.topicFilter }
        assertEquals(expected, snapshot.subscriptions.sortedBy { it.topicFilter })
        assertTrue(snapshot.receipts.isEmpty(), "Offline import cannot synthesize a QoS2 exchange identity")
        assertMessages(request.outbound, snapshot.outbound)
    }

    private fun assertMessages(expected: List<InflightMessage>, actual: List<InflightMessage>) {
        assertEquals(expected.map { it.messageId }.toSet(), actual.map { it.messageId }.toSet())
        assertEquals(expected.size, actual.size)
        val byId = actual.associateBy { it.messageId }
        expected.forEach { before ->
            val after = requireNotNull(byId[before.messageId])
            assertEquals(before.effectiveQos, after.effectiveQos)
            assertEquals(before.actualTopic, after.actualTopic)
            assertEquals(before.expiryInterval, after.expiryInterval)
            assertEquals(before.retryCount, after.retryCount)
            assertEquals(before.lastSendAt, after.lastSendAt)
            assertEquals(before.createdAt, after.createdAt)
            assertEquals(before.status, after.status)
            assertEquals(before.message.messageId(), after.message.messageId())
            assertEquals(before.message.qosLevel(), after.message.qosLevel())
            assertEquals(before.message.isDup, after.message.isDup)
            assertEquals(before.message.isRetain, after.message.isRetain)
            assertEquals(before.message.topicName(), after.message.topicName())
            assertArrayEquals(before.message.payload().bytes, after.message.payload().bytes)
            assertEquals(before.message.properties().listAll().map { it.propertyId() to it.value() },
                after.message.properties().listAll().map { it.propertyId() to it.value() })
        }
    }

    private fun contentType(message: InflightMessage): String? =
        message.message.properties().getProperty(MqttProperties.MqttPropertyType.CONTENT_TYPE.value())?.value() as? String

    private fun connect(port: Int, clientId: String, clean: Boolean, peers: MutableList<Socket>): Socket {
        val peer = Socket("127.0.0.1", port).apply { soTimeout = 10_000 }
        peers += peer
        peer.writePacket(0x10, encode {
            writeUTF("MQTT")
            writeByte(5)
            writeByte(if (clean) 2 else 0)
            writeShort(30)
            writeByte(5)
            writeByte(0x11)
            writeInt(if (clean) 0 else -1)
            writeUTF(clientId)
        })
        val connack = peer.readPacket()
        assertEquals(0x20, connack.header)
        assertEquals(if (clean) 0 else 1, connack.body[0].toInt())
        assertEquals(0, connack.body[1].toInt())
        return peer
    }

    private data class Publication(val topic: String, val packetId: Int, val payload: ByteArray,
        val contentType: String?, val subscriptionIdentifier: Int?)

    private data class Packet(val header: Int, val body: ByteArray) {
        fun publication(): Publication {
            assertEquals(3, header ushr 4)
            val input = DataInputStream(body.inputStream())
            val topic = input.readUTF()
            val packetId = input.readUnsignedShort()
            val properties = DataInputStream(ByteArray(input.readVariableInt()).also(input::readFully).inputStream())
            var contentType: String? = null
            var subscriptionId: Int? = null
            while (properties.available() > 0) {
                when (val id = properties.readVariableInt()) {
                    0x01 -> properties.readUnsignedByte()
                    0x02 -> properties.readInt()
                    0x03 -> contentType = properties.readUTF()
                    0x08 -> properties.readUTF()
                    0x09 -> properties.skipNBytes(properties.readUnsignedShort().toLong())
                    0x0B -> subscriptionId = properties.readVariableInt()
                    0x23 -> properties.readUnsignedShort()
                    0x26 -> { properties.readUTF(); properties.readUTF() }
                    else -> error("Unexpected PUBLISH property $id")
                }
            }
            return Publication(topic, packetId, input.readAllBytes(), contentType, subscriptionId)
        }
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }

    private fun encode(write: DataOutputStream.() -> Unit): ByteArray = ByteArrayOutputStream().also {
        DataOutputStream(it).use(write)
    }.toByteArray()

    private fun Socket.writePacket(header: Int, body: ByteArray) {
        getOutputStream().apply {
            write(header)
            var length = body.size
            do {
                val digit = length and 127
                length = length ushr 7
                write(digit or if (length > 0) 128 else 0)
            } while (length > 0)
            write(body)
            flush()
        }
    }

    private fun Socket.readPacket(): Packet {
        val input = DataInputStream(getInputStream())
        val header = input.readUnsignedByte()
        val length = input.readVariableInt()
        check(length <= 1024 * 1024) { "Recovery test received an oversized packet" }
        return Packet(header, ByteArray(length).also(input::readFully))
    }

    private fun DataInputStream.readVariableInt(): Int {
        var value = 0
        var multiplier = 1
        repeat(4) {
            val digit = readUnsignedByte()
            value += (digit and 127) * multiplier
            if (digit and 128 == 0) return value
            multiplier *= 128
        }
        error("Invalid MQTT variable integer")
    }
}
