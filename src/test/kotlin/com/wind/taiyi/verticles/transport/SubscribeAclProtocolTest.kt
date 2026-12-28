package com.wind.taiyi.verticles.transport

import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.Application
import com.wind.taiyi.auth.LocalStorageAuth
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientEvent
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.PublishAclRule
import com.wind.taiyi.storage.SubscribeAclRule
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.awaitBlockingUnordered
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.io.ByteArrayInputStream
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.io.InputStream
import java.net.Socket
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList

class SubscribeAclProtocolTest {
    @TempDir
    lateinit var workDir: Path

    @ParameterizedTest
    @ValueSource(ints = [4, 5])
    fun `subscription cannot broaden a single level ACL and the connection remains usable`(protocol: Int) = runBlocking {
        withBroker { port, storage ->
            storage.subscribeAclStorage.saveAclRule(SubscribeAclRule("subscriber", "a/+", true))
            storage.publishAclStorage.saveAclRule(PublishAclRule("publisher", "a/#", true))

            connect(port, "subscriber", protocol).use { subscriber ->
                subscriber.subscribe("a/#", 7, protocol)
                assertEquals(if (protocol == 5) 0x87 else 0x80, subscriber.subackReason(7, protocol),
                    "a/# includes topics outside the granted a/+ namespace")

                subscriber.subscribe("a/+", 8, protocol)
                assertEquals(1, subscriber.subackReason(8, protocol), "A permitted wildcard subscription remains authorized")

                connect(port, "publisher", protocol).use { publisher ->
                    publisher.publish("a/private/secret", "must not escape ACL", 21, protocol)
                    publisher.publish("a/public", "delivery barrier", 22, protocol)
                    publisher.assertPuback(21)
                    publisher.assertPuback(22)

                    // Both publications use the same publisher actor and subscriber transport.
                    // Receiving the later marker is a delivery barrier for the earlier secret;
                    // no timeout or instantaneous empty-queue check establishes the rejection.
                    val delivery = subscriber.readPacket()
                    assertEquals(0x32, delivery.type, "The authorized delivery must use QoS 1")
                    val body = DataInputStream(ByteArrayInputStream(delivery.body))
                    assertEquals("a/public", body.readUTF())
                    val deliveryId = body.readUnsignedShort()
                    if (protocol == 5) body.skipNBytes(readVariableLength(body).toLong())
                    assertEquals("delivery barrier", String(body.readAllBytes(), Charsets.UTF_8))
                    subscriber.writePacket(0x40, byteArrayOf((deliveryId ushr 8).toByte(), deliveryId.toByte()))
                    subscriber.writePacket(0xC0, byteArrayOf())
                    assertEquals(0xD0, subscriber.readPacket().type,
                        "No denied delivery may precede the subsequent PINGRESP")
                }
            }
        }
    }

    @Test
    fun `subscription ACL covers complete filter languages and retains any allowed rule semantics`() = runBlocking {
        withBroker { _, storage ->
            val authorization = LocalStorageAuth(storage)
            // Literal expectations include counterexamples such as a for a/+/# versus a/#,
            // and / for /+/+/# versus /#. An empty Topic Name itself is never publishable.
            val cases = listOf(
                Triple("a/+", "a/#", false), Triple("a/#", "a", true),
                Triple("a/#", "a/+", true), Triple("a/#", "a/+/c", true),
                Triple("a/+", "a/", true), Triple("a/+", "a", false),
                Triple("a/", "a/+", false), Triple("a/+", "a/+", true),
                Triple("a/public", "a/public", true), Triple("a/public", "a/private", false),
                Triple("a/+/c", "a/+/+", false), Triple("a/+/+", "a/+/c", true),
                Triple("a/+/#", "a/#", false), Triple("a/#", "a/+/#", true),
                Triple("a/+/+/#", "a/+/#", false), Triple("+/#", "#", true),
                Triple("#", "+/#", true), Triple("+", "#", false),
                Triple("/+/#", "/#", true), Triple("+/+/#", "/#", true),
                Triple("/+/+/#", "/#", false), Triple("+/+/#", "+/#", false),
                Triple("/", "/", true), Triple("+/+", "/", true),
                Triple("a//+", "a//", true), Triple("a/+", "a//", false),
                Triple("#", "\$SYS/#", false), Triple("+/#", "\$SYS/#", false),
                Triple("+", "\$SYS", false), Triple("\$SYS/#", "\$SYS", true),
                Triple("\$SYS/+", "\$SYS/#", false),
                Triple("\$SYS/#", "\$SYS/+", true),
                Triple("a/+", "a/\$SYS", true), Triple("#", "a/\$SYS", true),
                Triple("", "a", false), Triple("#", "", false),
                Triple("a/#/b", "a/#/b", false), Triple("#", "a/#/b", false),
                Triple("a+", "a+", false), Triple("#", "a+", false),
                Triple("a/#x", "a", false), Triple("a\u0000b", "a\u0000b", false)
            )
            val mismatches = mutableListOf<String>()
            for ((index, case) in cases.withIndex()) {
                val (allowed, requested, expected) = case
                val clientId = "filter-case-$index"
                storage.subscribeAclStorage.saveAclRule(SubscribeAclRule(clientId, allowed, true))
                val actual = authorization.checkSubscribePermission(clientId, requested)
                if (actual != expected) mismatches += "$allowed covers $requested: expected $expected, got $actual"
            }
            assertTrue(mismatches.isEmpty(), mismatches.joinToString("\n"))

            storage.subscribeAclStorage.saveAclRule(SubscribeAclRule("combined", "a/#", false))
            storage.subscribeAclStorage.saveAclRule(SubscribeAclRule("combined", "a/+", true))
            storage.subscribeAclStorage.saveAclRule(SubscribeAclRule("combined", "b/#", true))
            assertTrue(authorization.checkSubscribePermission("combined", "a/public"),
                "Existing any-allowed policy does not turn a false rule into a deny override")
            assertTrue(authorization.checkSubscribePermission("combined", "b/#"))
            assertEquals(false, authorization.checkSubscribePermission("combined", "a/#"))
            assertEquals(false, authorization.checkSubscribePermission("combined", "c/#"))
            assertEquals(false, authorization.checkSubscribePermission("no-rules", "a/public"))
        }
    }

    private suspend fun withBroker(block: suspend (Int, IgniteStorageManager) -> Unit) {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousShardKeys = runCatching { Application.shardKeyGenerator }.getOrNull()
        val previousCluster = Application.isCluster
        val previousSharding = Application.isSharding
        var ignite: Ignite? = null
        var vertx: Vertx? = null
        var scope: CoroutineScope? = null
        var storage: IgniteStorageManager? = null
        var manager: ClientManager? = null
        var processor: MqttMessageProcessor? = null
        var primary: Throwable? = null
        val clients = CopyOnWriteArrayList<MqttClient>()
        try {
            val activeIgnite = Ignition.start(igniteConfiguration()).also { ignite = it }
            val activeVertx = Vertx.vertx().also { vertx = it }
            val activeScope = CoroutineScope(SupervisorJob() + activeVertx.dispatcher()).also { scope = it }
            val activeStorage = IgniteStorageManager(activeIgnite, CacheConfigurations.fromJson(JsonObject())).also { storage = it }
            Application.config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject().put("checkAuthorization", true)))
            Application.nodeId = "subscribe-acl-test"
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.subTreeManager = SubscriptionTreeManager(activeStorage)
            Application.isCluster = false
            Application.isSharding = false
            val activeManager = ClientManager(Application.config.mqtt).also { manager = it }
            val activeProcessor = MqttMessageProcessor(activeVertx, activeManager, AuthManager(activeStorage),
                activeStorage, Application.config.mqtt, activeScope).also { processor = it }
            val server = MqttServer.create(activeVertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
            server.endpointHandler { endpoint ->
                val client = activeManager.createClient(endpoint, activeVertx)
                clients.add(client)
                client.setupClientHandlers()
                activeScope.launch {
                    val connected = withContext(NonCancellable) {
                        awaitBlockingUnordered {
                            val owned = activeStorage.ownedSessionStorage
                            owned.activate(owned.beginConnect(client.connectRequest(
                                Application.nodeId, activeStorage.nodeBootId)))
                        }
                    }
                    client.bindSessionOwner(connected.owner, activeStorage.ownedSessionStorage)
                    client.startEventProcessor { current, event ->
                        when (event) {
                            is ClientEvent.Subscribe -> activeProcessor.handleSubscribe(current, event.message)
                            is ClientEvent.Publish -> activeProcessor.handlePublish(current, event.message)
                            is ClientEvent.PubAck -> activeProcessor.handlePubAck(current, event.messageId)
                            is ClientEvent.Disconnect -> activeProcessor.handleDisconnect(current, event.reason)
                            ClientEvent.Close -> activeProcessor.handleClientClose(current)
                            else -> error("Unexpected event in subscription ACL fixture: $event")
                        }
                    }
                    endpoint.accept(connected.sessionPresent)
                }
            }.listen().coAwait()
            block(server.actualPort(), activeStorage)
        } catch (failure: Throwable) {
            primary = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                suspend fun attempt(cleanup: suspend () -> Unit) {
                    runCatching { cleanup() }.onFailure { failures += it }
                }
                val activeProcessor = processor
                attempt { if (activeProcessor != null) manager?.closeClients(clients) { activeProcessor.handleClientClose(it) } }
                attempt { activeProcessor?.clear()?.coAwait() }
                attempt { scope?.cancel() }
                attempt { vertx?.close()?.coAwait() }
                attempt { storage?.shutdown() ?: ignite?.close() }
                previousConfig?.let { Application.config = it }
                previousNode?.let { Application.nodeId = it }
                previousHandlers?.let { Application.handlerRegistry = it }
                previousTree?.let { Application.subTreeManager = it }
                previousShardKeys?.let { Application.shardKeyGenerator = it }
                Application.isCluster = previousCluster
                Application.isSharding = previousSharding
                if (failures.isNotEmpty()) {
                    val failure = primary
                    if (failure != null) failures.forEach { if (it !== failure) failure.addSuppressed(it) }
                    else throw IllegalStateException("Failed to close subscription ACL fixture", failures.first()).apply {
                        failures.drop(1).forEach { addSuppressed(it) }
                    }
                }
            }
        }
    }

    private fun connect(port: Int, clientId: String, protocol: Int): Socket {
        val socket = Socket("127.0.0.1", port).apply { soTimeout = 10_000 }
        try {
            socket.writePacket(0x10, encode {
                writeUTF("MQTT")
                writeByte(protocol)
                writeByte(2)
                writeShort(30)
                if (protocol == 5) writeByte(0)
                writeUTF(clientId)
            })
            val connack = socket.readPacket()
            assertEquals(0x20, connack.type)
            assertEquals(0, connack.body[1].toInt(), "The real MQTT connection must be accepted")
            return socket
        } catch (failure: Throwable) {
            runCatching { socket.close() }.exceptionOrNull()?.let { failure.addSuppressed(it) }
            throw failure
        }
    }

    private fun Socket.subscribe(filter: String, packetId: Int, protocol: Int) = writePacket(0x82, encode {
        writeShort(packetId)
        if (protocol == 5) writeByte(0)
        writeUTF(filter)
        writeByte(1)
    })

    private fun Socket.subackReason(packetId: Int, protocol: Int): Int {
        val packet = readPacket()
        assertEquals(0x90, packet.type)
        val body = DataInputStream(ByteArrayInputStream(packet.body))
        assertEquals(packetId, body.readUnsignedShort())
        if (protocol == 5) body.skipNBytes(readVariableLength(body).toLong())
        assertEquals(1, body.available(), "Exactly one filter must have exactly one SUBACK reason")
        return body.readUnsignedByte()
    }

    private fun Socket.publish(topic: String, payload: String, packetId: Int, protocol: Int) = writePacket(0x32, encode {
        writeUTF(topic)
        writeShort(packetId)
        if (protocol == 5) writeByte(0)
        write(payload.toByteArray(Charsets.UTF_8))
    })

    private fun Socket.assertPuback(packetId: Int) {
        val packet = readPacket()
        assertEquals(0x40, packet.type)
        assertEquals(packetId, DataInputStream(ByteArrayInputStream(packet.body)).readUnsignedShort())
    }

    private fun Socket.writePacket(type: Int, body: ByteArray) {
        getOutputStream().apply {
            write(type)
            var remaining = body.size
            do {
                var next = remaining % 128
                remaining /= 128
                if (remaining > 0) next = next or 0x80
                write(next)
            } while (remaining > 0)
            write(body)
            flush()
        }
    }

    private fun Socket.readPacket(): Packet {
        val input = getInputStream()
        val type = input.read()
        assertTrue(type >= 0, "Connection closed before the expected MQTT packet")
        val length = readVariableLength(input)
        val body = input.readNBytes(length)
        assertEquals(length, body.size, "Truncated MQTT packet")
        return Packet(type, body)
    }

    private fun readVariableLength(input: InputStream): Int {
        var value = 0
        var multiplier = 1
        repeat(4) {
            val next = input.read()
            check(next >= 0) { "Truncated MQTT variable integer" }
            value += (next and 0x7f) * multiplier
            if (next and 0x80 == 0) return value
            multiplier *= 128
        }
        error("Invalid MQTT variable integer")
    }

    private fun encode(block: DataOutputStream.() -> Unit): ByteArray = ByteArrayOutputStream().also { bytes ->
        DataOutputStream(bytes).use(block)
    }.toByteArray()

    private data class Packet(val type: Int, val body: ByteArray)

    private fun igniteConfiguration() = IgniteConfiguration().apply {
        userAttributes = mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION)
        setIgniteInstanceName("subscribe-acl-${UUID.randomUUID()}")
        setConsistentId("subscribe-acl-test")
        setGridLogger(Slf4jLogger())
        setFailureHandler(StopNodeFailureHandler())
        setWorkDirectory(workDir.toString())
        setLocalHost("127.0.0.1")
        setClusterStateOnStart(ClusterState.ACTIVE)
        setConnectorConfiguration(null)
        setClientConnectorConfiguration(null)
        setMetricsLogFrequency(0)
        setPublicThreadPoolSize(2)
        setSystemThreadPoolSize(2)
        setStripedPoolSize(2)
        setQueryThreadPoolSize(2)
        setDataStreamerThreadPoolSize(2)
        setServiceThreadPoolSize(2)
        setUtilityCachePoolSize(2)
        setManagementThreadPoolSize(2)
        setRebalanceThreadPoolSize(1)
        setAsyncCallbackPoolSize(2)
        setCommunicationSpi(TcpCommunicationSpi().apply { setSelectorsCount(1) })
        setDiscoverySpi(TcpDiscoverySpi().apply {
            setLocalAddress("127.0.0.1")
            setIpFinder(TcpDiscoveryVmIpFinder(true))
        })
        setDataStorageConfiguration(DataStorageConfiguration().apply {
            setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                setInitialSize(32L * 1024 * 1024)
                setMaxSize(256L * 1024 * 1024)
                setPersistenceEnabled(false)
            })
        })
    }
}
