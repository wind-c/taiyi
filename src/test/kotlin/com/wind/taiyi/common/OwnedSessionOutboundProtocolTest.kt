package com.wind.taiyi.common

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.ignite.IgniteOwnedSessionStorage
import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.utils.awaitStorageOperation
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.MqttServer
import io.vertx.mqtt.MqttServerOptions
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.launch
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.java.JavaLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.io.DataInputStream
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.file.Path
import java.util.UUID
import java.util.logging.Level
import java.util.logging.Logger

class OwnedSessionOutboundProtocolTest {
    @TempDir
    lateinit var workDir: Path

    @Test
    fun `new outbound publish preserves restored packet identifiers and is stored before reaching the peer`(): Unit = runBlocking {
        Ignition.start(igniteConfiguration()).use { ignite ->
            val storage = storage(ignite)
            val node = ignite.cluster().localNode()
            val first = storage.activate(storage.beginConnect(SessionConnectRequest(
                CLIENT_ID, node.consistentId().toString(), node.id(), UUID.randomUUID().toString(), 4, false, 0xFFFFFFFFL
            )))
            storage.saveInflight(first.owner, InflightDirection.OUTBOUND, InflightMessage(
                1, publication("old/topic", byteArrayOf(1)), MqttQoS.AT_LEAST_ONCE, "old/topic",
                status = InflightStatus.WAITING_FOR_PUBACK
            ))
            storage.disconnect(first.owner)
            storage.completeDisconnection(first.owner)

            val vertx = Vertx.vertx()
            val accepted = CompletableDeferred<MqttClient>()
            var client: MqttClient? = null
            try {
                val server = MqttServer.create(vertx, MqttServerOptions().setHost("127.0.0.1").setPort(0))
                server.endpointHandler { endpoint ->
                    val runtime = MqttClient(endpoint, vertx, NoOpRateLimiter())
                    client = runtime
                    runtime.clientScope.launch {
                        try {
                            // The public connection binding receives the real restored owner and state.
                            val restored = awaitStorageOperation {
                                storage.activate(storage.beginConnect(SessionConnectRequest(
                                    CLIENT_ID, node.consistentId().toString(), node.id(), runtime.connectionId, 4, false, 0xFFFFFFFFL
                                )))
                            }
                            runtime.bindSessionOwner(restored.owner, storage)
                            restored.snapshot.outbound.forEach(runtime::addInflightMessage)
                            runtime.setupClientHandlers()
                            endpoint.accept(restored.sessionPresent)
                            accepted.complete(runtime)
                        } catch (failure: Exception) {
                            accepted.completeExceptionally(failure)
                            endpoint.close()
                        }
                    }
                }.listen().coAwait()

                Socket().use { peer ->
                    runInterruptible(Dispatchers.IO) {
                        peer.soTimeout = 5000
                        peer.connect(InetSocketAddress("127.0.0.1", server.actualPort()), 5000)
                        val connect = Buffer.buffer().appendShort(4).appendString("MQTT").appendByte(4)
                            .appendByte(0).appendShort(30).appendShort(CLIENT_ID.length.toShort()).appendString(CLIENT_ID)
                        peer.getOutputStream().write(Buffer.buffer().appendByte(0x10).appendByte(connect.length().toByte())
                            .appendBuffer(connect).bytes)
                        assertEquals(0x20, readPacket(peer).first)
                    }
                    val runtime = withTimeout(5000) { accepted.await() }
                    val payload = byteArrayOf(2, 0, -2)
                    runtime.publishMessageFuture(publication("new/topic", payload), MqttQoS.AT_LEAST_ONCE).coAwait()
                    val packet = runInterruptible(Dispatchers.IO) { readPacket(peer) }
                    assertEquals(0x32, packet.first)
                    val body = DataInputStream(packet.second.inputStream())
                    assertEquals("new/topic", body.readUTF())
                    val packetId = body.readUnsignedShort()
                    assertEquals(2, packetId, "A new connection must not reuse a restored inflight packet identifier")
                    assertArrayEquals(payload, body.readBytes())
                    val owner = requireNotNull(runtime.sessionOwner)
                    val committed = storage.getInflight(owner, InflightDirection.OUTBOUND, packetId)
                    assertNotNull(committed, "The peer must never observe a PUBLISH before its fenced state exists")
                    assertArrayEquals(payload, requireNotNull(committed).message.payload().bytes)
                    assertEquals("old/topic", requireNotNull(storage.getInflight(owner, InflightDirection.OUTBOUND, 1)).actualTopic)
                }
            } finally {
                client?.closeResources()
                vertx.close().coAwait()
            }
        }
    }

    private fun publication(topic: String, payload: ByteArray) = MqttPublishMessage.create(
        71, MqttQoS.AT_LEAST_ONCE, false, false, topic, Buffer.buffer(payload)
    )

    private fun readPacket(peer: Socket): Pair<Int, ByteArray> {
        val input = DataInputStream(peer.getInputStream())
        val header = input.readUnsignedByte()
        var remaining = 0
        var multiplier = 1
        do {
            val digit = input.readUnsignedByte()
            remaining += (digit and 127) * multiplier
            multiplier *= 128
        } while (digit and 128 != 0)
        return header to ByteArray(remaining).also(input::readFully)
    }

    private fun storage(ignite: Ignite) = IgniteOwnedSessionStorage(
        ignite, cache(IgniteOwnedSessionStorage.HEADER_CACHE_NAME), cache(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME),
        cache(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME), cache(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME),
        cache(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME)
    )

    private fun cache(name: String) = CacheConfig.fromJson(JsonObject().put("name", name).put("backups", 0))

    private fun igniteConfiguration() = IgniteConfiguration().apply {
        setIgniteInstanceName("outbound-owner-${UUID.randomUUID()}")
        setConsistentId("outbound-owner-test")
        setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
        setLocalHost("127.0.0.1")
        setGridLogger(JavaLogger(Logger.getAnonymousLogger().apply { level = Level.WARNING; useParentHandlers = false }, false))
        setFailureHandler(StopNodeFailureHandler())
        setWorkDirectory(workDir.toString())
        setClusterStateOnStart(ClusterState.ACTIVE)
        setMetricsLogFrequency(0)
        setClientConnectorConfiguration(null)
        setPublicThreadPoolSize(2)
        setSystemThreadPoolSize(2)
        setStripedPoolSize(2)
        setQueryThreadPoolSize(2)
        setDataStreamerThreadPoolSize(2)
        setServiceThreadPoolSize(2)
        setUtilityCachePoolSize(2)
        setManagementThreadPoolSize(2)
        setAsyncCallbackPoolSize(2)
        setRebalanceThreadPoolSize(1)
        setCommunicationSpi(TcpCommunicationSpi().setSelectorsCount(1))
        setDiscoverySpi(TcpDiscoverySpi().apply { setIpFinder(TcpDiscoveryVmIpFinder(true)) })
        setDataStorageConfiguration(DataStorageConfiguration().apply {
            setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                setInitialSize(32L * 1024 * 1024)
                setMaxSize(128L * 1024 * 1024)
                setPersistenceEnabled(false)
            })
        })
    }

    companion object {
        private const val CLIENT_ID = "outbound-owner-device"
    }
}
