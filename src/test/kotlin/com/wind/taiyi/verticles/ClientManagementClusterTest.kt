package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.common.SessionOwnerHeaders
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.ClientRecord
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.remote.RemoteDistributionVerticle
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.EventBusOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.spi.cluster.ignite.IgniteClusterManager
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Test
import java.io.DataInputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.net.SocketTimeoutException
import java.nio.file.Files
import java.nio.file.Path
import java.util.Base64
import java.util.UUID
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

class ClientManagementClusterTest {
    @Test
    fun `remote envelopes deliver only to the exact current TCP subscriber connection`() = withCluster {
        val topic = "owner/fence"
        withTimeout(20_000) {
            runInterruptible(Dispatchers.IO) {
                socket.soTimeout = 10_000
                socket.connect(InetSocketAddress("127.0.0.1", brokerPort), 5_000)
                val connect = Buffer.buffer().appendShort(4).appendString("MQTT")
                    .appendByte(5).appendByte(2).appendShort(60).appendByte(0)
                    .appendShort(CLIENT_ID.length.toShort()).appendString(CLIENT_ID)
                socket.getOutputStream().write(packet(0x10, connect))
                assertEquals(0x20, readPacket(socket).first)
                val subscribe = Buffer.buffer().appendShort(1).appendByte(0)
                    .appendShort(topic.length.toShort()).appendString(topic).appendByte(0)
                socket.getOutputStream().write(packet(0x82, subscribe))
                val (header, body) = readPacket(socket)
                assertEquals(0x90, header)
                assertEquals(0, body.last().toInt(), "The real subscriber must receive QoS 0 SUBACK")
            }
        }
        val owner = requireNotNull(runInterruptible(Dispatchers.IO) {
            storageB.ownedSessionStorage.getClient(CLIENT_ID)?.sessionOwner
        })
        val deployment = withTimeout(15_000) {
            remoteVertx.deployVerticle(RemoteDistributionVerticle()).coAwait()
        }
        try {
            val publication = TransmissiblePublishMessage(
                targetNodeId = NODE_B, subscriberIds = setOf(CLIENT_ID),
                clientId = "publisher", nodeId = NODE_A, actualTopic = topic, timestamp = 123456789L,
                message = MqttPublishMessageImpl(-1, MqttQoS.AT_MOST_ONCE, false, false, topic,
                    Buffer.buffer("owner-checked"), MqttProperties.NO_PROPERTIES), sequence = 73L)
            val staleOwners = listOf(null,
                mapOf(CLIENT_ID to owner.copy(connectionId = "retired-connection")),
                mapOf(CLIENT_ID to owner.copy(nodeBootId = UUID.randomUUID())))
            for (owners in staleOwners) {
                withTimeout(10_000) {
                    apiVertx.eventBus().request<JsonObject>(EventBusAddress.distributeMessageAddr(NODE_B),
                        publication.copy(subscriberOwners = owners), DeliveryOptions().setSendTimeout(5_000)).coAwait()
                }
                runInterruptible(Dispatchers.IO) {
                    socket.soTimeout = 200
                    assertThrows(SocketTimeoutException::class.java, { readPacket(socket) },
                        "A missing, retired connection, or retired boot fence must not publish to the current peer")
                }
            }
            // Keep the same publication identity: rejected old routes must not suppress
            // a later envelope carrying the current exact connection fence.
            apiVertx.eventBus().request<JsonObject>(EventBusAddress.distributeMessageAddr(NODE_B),
                publication.copy(subscriberOwners = mapOf(CLIENT_ID to owner)),
                DeliveryOptions().setSendTimeout(5_000)).coAwait()
            runInterruptible(Dispatchers.IO) {
                socket.soTimeout = 5_000
                val (header, body) = readPacket(socket)
                assertEquals(0x30, header)
                val input = DataInputStream(body.inputStream())
                assertEquals(topic, input.readUTF())
                assertEquals(0, input.readUnsignedByte(), "No PUBLISH properties were sent")
                assertEquals("owner-checked", String(input.readAllBytes(), Charsets.UTF_8))
                socket.getOutputStream().write(byteArrayOf(0xC0.toByte(), 0))
                assertEquals(0xD0, readPacket(socket).first,
                    "Owner validation must leave the current network connection usable")
            }
        } finally {
            withContext(NonCancellable) {
                withTimeout(15_000) { remoteVertx.undeploy(deployment).coAwait() }
            }
        }
    }

    @Test
    fun `stale connection tokens cannot kick or hand off the current MQTT connection`() = withCluster {
        withTimeout(20_000) {
            runInterruptible(Dispatchers.IO) {
                socket.soTimeout = 15_000
                socket.connect(InetSocketAddress("127.0.0.1", brokerPort), 5_000)
                val connect = Buffer.buffer().appendShort(4).appendString("MQTT")
                    .appendByte(5).appendByte(2).appendShort(60).appendByte(0)
                    .appendShort(CLIENT_ID.length.toShort()).appendString(CLIENT_ID)
                socket.getOutputStream().write(packet(0x10, connect))
                val (header, acknowledgement) = readPacket(socket)
                assertEquals(0x20, header)
                assertEquals(0, acknowledgement[1].toInt())
            }
        }
        val owner = withTimeout(10_000) {
            var found = runInterruptible(Dispatchers.IO) { storageB.ownedSessionStorage.getClient(CLIENT_ID)?.sessionOwner }
            while (found == null) {
                delay(10)
                found = runInterruptible(Dispatchers.IO) { storageB.ownedSessionStorage.getClient(CLIENT_ID)?.sessionOwner }
            }
            requireNotNull(found)
        }
        val stale = owner.copy(connectionId = "retired-${owner.connectionId}")
        for (address in listOf(EventBusAddress.clientKickAddr(owner.nodeId),
            EventBusAddress.sessionHandoffAddr(owner.nodeId, owner.nodeBootId))) {
            val rejection = runCatching {
                remoteVertx.eventBus().request<Boolean>(address, CLIENT_ID, SessionOwnerHeaders.options(stale, 5_000)).coAwait()
            }.exceptionOrNull()
            assertTrue(rejection is ReplyException, "A stale connection token must receive a rejection")
            assertEquals(ReplyFailure.RECIPIENT_FAILURE, (rejection as ReplyException).failureType(),
                "An absent consumer cannot establish that owner validation rejected the request")
            runInterruptible(Dispatchers.IO) {
                socket.getOutputStream().write(byteArrayOf(0xC0.toByte(), 0))
                val (header, body) = readPacket(socket)
                assertEquals(0xD0, header, "The current MQTT connection must remain usable after stale control")
                assertTrue(body.isEmpty())
            }
        }
        val terminated = remoteVertx.eventBus().request<Boolean>(EventBusAddress.clientKickAddr(owner.nodeId),
            CLIENT_ID, SessionOwnerHeaders.options(owner, 10_000)).coAwait().body()
        assertTrue(terminated)
        assertEquals(-1, runInterruptible(Dispatchers.IO) { socket.getInputStream().read() },
            "The exact current owner must still be able to terminate its connection")
        assertNull(managerB.getClient(CLIENT_ID))
    }

    @Test
    fun `HTTP on an empty broker kicks a real MQTT connection owned by another cluster node`() = withCluster {
        // Cold session SQL preparation is allowed the broker's configured 10-second
        // handshake budget. Keep the peer and assertion budgets outside that boundary.
        withTimeout(20_000) {
            runInterruptible(Dispatchers.IO) {
                socket.soTimeout = 15_000
                socket.connect(InetSocketAddress("127.0.0.1", brokerPort), 5_000)
                val connect = Buffer.buffer().appendShort(4).appendString("MQTT")
                    .appendByte(5).appendByte(2).appendShort(60).appendByte(0)
                    .appendShort(CLIENT_ID.length.toShort()).appendString(CLIENT_ID)
                socket.getOutputStream().write(packet(0x10, connect))
                val (header, acknowledgement) = readPacket(socket)
                assertEquals(0x20, header)
                assertEquals(0, acknowledgement[1].toInt(), "The remote broker must accept MQTT CONNECT")
            }
            while (!runInterruptible(Dispatchers.IO) {
                storageA.clientStorage.getClient(CLIENT_ID)?.let { it.isConnected && it.nodeId == NODE_B } == true
            }) delay(10)
        }
        val runtime = requireNotNull(managerB.getClient(CLIENT_ID))
        assertNull(managerA.getClient(CLIENT_ID), "The API node must not own the target runtime")
        assertEquals(0, managerA.getActiveClientCount())

        val online = status(CLIENT_ID)
        assertEquals(200, online.statusCode(), online.bodyAsString())
        assertEquals(CLIENT_ID, online.bodyAsJsonObject().getString("clientId"))
        assertTrue(online.bodyAsJsonObject().getBoolean("online"),
            "Status requested on A must describe the actual runtime on B")

        val response = withTimeout(10_000) {
            http.post(apiPort, "127.0.0.1", "/api/user/$CLIENT_ID/kick")
                .timeout(10_000).putHeader("Authorization", "Bearer ${administratorToken()}")
                .send().coAwait()
        }

        assertEquals(200, response.statusCode(), response.bodyAsString())
        assertTrue(response.bodyAsJsonObject().getBoolean("success"))
        assertEquals(-1, withTimeout(10_000) {
            runInterruptible(Dispatchers.IO) { socket.getInputStream().read() }
        }, "Confirmed cross-node kick must close the remote TCP connection")
        assertNull(managerB.getClient(CLIENT_ID))
        assertTrue(runtime.clientScope.coroutineContext.job.isCompleted,
            "Success must acknowledge the owning node's completed termination")
        assertNull(managerA.getClient(CLIENT_ID))
        withTimeout(10_000) {
            runInterruptible(Dispatchers.IO) {
                listOf(storageA, storageB).forEach { storage ->
                    val offline = requireNotNull(storage.clientStorage.getClient(CLIENT_ID))
                    assertFalse(offline.isConnected)
                    assertEquals(NODE_B, offline.nodeId)
                    assertTrue(requireNotNull(offline.lastLeavedAt) >= offline.lastLoginAt)
                }
            }
        }
        val offline = status(CLIENT_ID)
        assertEquals(200, offline.statusCode(), offline.bodyAsString())
        assertEquals(CLIENT_ID, offline.bodyAsJsonObject().getString("clientId"))
        assertFalse(offline.bodyAsJsonObject().getBoolean("online"))
    }

    @Test
    fun `stale online ownership returns unavailable after the remote connection deployment stops`() = withCluster {
        val clientId = "stale-remote-client"
        withTimeout(15_000) {
            runInterruptible(Dispatchers.IO) {
                val sessions = storageB.ownedSessionStorage
                sessions.activate(sessions.beginConnect(SessionConnectRequest(clientId, NODE_B, storageB.nodeBootId,
                    UUID.randomUUID().toString(), 5, false, 0xFFFFFFFFL)))
            }
            remoteVertx.undeploy(remoteConnectionDeployment).coAwait()
        }

        val status = status(clientId)
        assertEquals(503, status.statusCode(), status.bodyAsString())
        assertFalse(status.bodyAsJsonObject().getBoolean("success"))
        val kick = withTimeout(10_000) {
            http.post(apiPort, "127.0.0.1", "/api/user/$clientId/kick")
                .timeout(10_000).putHeader("Authorization", "Bearer ${administratorToken()}")
                .send().coAwait()
        }
        assertEquals(503, kick.statusCode(), kick.bodyAsString())
        assertFalse(kick.bodyAsJsonObject().getBoolean("success"))
        assertNull(managerA.getClient(clientId))
        assertNull(managerB.getClient(clientId))
        withTimeout(10_000) {
            runInterruptible(Dispatchers.IO) {
                assertTrue(requireNotNull(storageA.clientStorage.getClient(clientId)).isConnected,
                    "An unavailable owner must not be reported as a confirmed offline runtime")
            }
        }
    }

    private suspend fun Fixture.status(clientId: String) = withTimeout(10_000) {
        http.get(apiPort, "127.0.0.1", "/api/user/$clientId/status")
            .timeout(10_000).putHeader("Authorization", "Bearer ${administratorToken()}")
            .send().coAwait()
    }

    private fun withCluster(test: suspend Fixture.() -> Unit) = runBlocking<Unit> {
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousStorage = runCatching { Application.storageManager }.getOrNull()
        val previousManager = runCatching { Application.clientManager }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousHandlers = runCatching { Application.handlerRegistry }.getOrNull()
        val previousShardKeys = runCatching { Application.shardKeyGenerator }.getOrNull()
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        val previousMetrics = Application.metricsCollector
        val previousCluster = Application.isCluster
        val previousSharding = Application.isSharding
        val work = Files.createTempDirectory("taiyi-client-management-cluster-")
        val ports = freePorts(11)
        val nodes = mutableListOf<Ignite>()
        val instances = mutableListOf<Vertx>()
        val stores = mutableListOf<IgniteStorageManager>()
        val managers = mutableListOf<ClientManager>()
        val sessionDeployments = mutableListOf<Pair<Vertx, String>>()
        val connectionDeployments = mutableListOf<Pair<Vertx, String>>()
        val apiDeployments = mutableListOf<Pair<Vertx, String>>()
        val socket = Socket()
        var http: WebClient? = null
        try {
            repeat(2) { index ->
                Application.nodeId = if (index == 0) NODE_A else NODE_B
                nodes += withTimeout(30_000) {
                    runInterruptible(Dispatchers.IO) { Ignition.start(nodeConfig(index, ports, work)) }
                }
            }
            assertEquals(2, nodes.first().cluster().nodes().size)
            for ((index, node) in nodes.withIndex()) {
                val vertx = withTimeout(30_000) {
                    Vertx.builder().with(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(8)
                        .setEventBusOptions(EventBusOptions().setHost("127.0.0.1").setPort(ports[4 + index])))
                        .withClusterManager(IgniteClusterManager(node)).buildClustered().coAwait()
                }
                instances += vertx
                vertx.eventBus().registerDefaultCodec(TransmissiblePublishMessage::class.java, TransmissiblePublishMessageCodec())
                vertx.configureBlockingTasks(maxConcurrent = 8, maxQueued = 16)
                val storage = withTimeout(30_000) {
                    runInterruptible(Dispatchers.IO) {
                        IgniteStorageManager(node, CacheConfigurations.fromJson(JsonObject()))
                    }
                }
                stores += storage
                val configuration = TaiyiConfig.fromJson(JsonObject()
                    .put("vertx", JsonObject().put("cluster", JsonObject().put("enabled", true)))
                    .put("mqtt", JsonObject().put("allowAnonymous", true).put("checkAuthorization", false)
                        .put("maxConnections", 4).put("connectionTimeout", 10_000)
                        .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", ports[6 + index]))
                        .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", ports[8 + index]))))
                val manager = ClientManager(configuration.mqtt)
                managers += manager
                // Construction captures each deployment's own collaborators. Only B accepts a handshake;
                // global references remain B afterwards. This is not a claim of JVM-global node isolation.
                Application.config = configuration
                Application.storageManager = storage
                Application.clientManager = manager
                Application.subTreeManager = SubscriptionTreeManager(storage)
                Application.handlerRegistry = HandlerRegistry()
                Application.shardKeyGenerator = ShardingKeyGenerator()
                Application.nodeId = if (index == 0) NODE_A else NODE_B
                Application.metricsCollector = null
                Application.isCluster = true
                Application.isSharding = false
                withTimeout(15_000) {
                    sessionDeployments += vertx to vertx.deployVerticle(SessionMaintainVerticle(manager, storage)).coAwait()
                    connectionDeployments += vertx to vertx.deployVerticle(ConnectionVerticle()).coAwait()
                    if (index == 0) {
                        runInterruptible(Dispatchers.IO) {
                            storage.loginAuthStorage.saveUser(LoginAuthRecord(
                                username = "operator", password = "unused", id = "admin-id", roles = setOf("admin")))
                        }
                        apiDeployments += vertx to vertx.deployVerticle(ApiServerVerticle(),
                            DeploymentOptions().setConfig(JsonObject().put("port", ports[10])
                                .put("jwt", JsonObject().put("secret", SECRET)))).coAwait()
                    }
                }
            }
            val client = WebClient.create(instances.first())
            http = client
            awaitRemoteEventBus(instances.first(), instances.last())
            Fixture(client, ports[10], ports[7], socket, stores[0], stores[1], managers[0], managers[1],
                instances[0], instances[1], connectionDeployments[1].second).test()
        } finally {
            try {
                withContext(NonCancellable) {
                    val failures = mutableListOf<Throwable>()
                    suspend fun finish(action: suspend () -> Unit) {
                        runCatching { withTimeout(20_000) { action() } }.onFailure { failures.add(it) }
                    }
                    finish { socket.close() }
                    finish { http?.close() }
                    // Drain each deployment while both clustered buses and both Ignite nodes remain available.
                    (apiDeployments.asReversed() + connectionDeployments.asReversed() + sessionDeployments.asReversed())
                        .forEach { (instance, deployment) ->
                            if (deployment in instance.deploymentIDs()) {
                                finish { instance.undeploy(deployment).coAwait() }
                            }
                        }
                    instances.asReversed().forEach { instance -> finish { instance.close().coAwait() } }
                    nodes.asReversed().forEach { node -> finish { runInterruptible(Dispatchers.IO) { node.close() } } }
                    finish { runInterruptible(Dispatchers.IO) { check(work.toFile().deleteRecursively()) } }
                    if (failures.isNotEmpty()) throw IllegalStateException("Cluster test cleanup failed", failures.first()).apply {
                        failures.drop(1).forEach { addSuppressed(it) }
                    }
                }
            } finally {
                previousConfig?.let { Application.config = it }
                previousStorage?.let { Application.storageManager = it }
                previousManager?.let { Application.clientManager = it }
                previousTree?.let { Application.subTreeManager = it }
                previousHandlers?.let { Application.handlerRegistry = it }
                previousShardKeys?.let { Application.shardKeyGenerator = it }
                previousNode?.let { Application.nodeId = it }
                Application.metricsCollector = previousMetrics
                Application.isCluster = previousCluster
                Application.isSharding = previousSharding
            }
        }
    }

    private suspend fun awaitRemoteEventBus(from: Vertx, to: Vertx) {
        val address = "test.client-management.ready.${UUID.randomUUID()}"
        val probe = to.eventBus().consumer<String>(address) { it.reply(NODE_B) }
        try {
            withTimeout(10_000) {
                probe.completion().coAwait()
                var reached = false
                while (!reached) {
                    try {
                        assertEquals(NODE_B, from.eventBus().request<String>(address, "ready",
                            DeliveryOptions().setSendTimeout(500)).coAwait().body())
                        reached = true
                    } catch (failure: ReplyException) {
                        if (failure.failureType() != ReplyFailure.NO_HANDLERS &&
                            failure.failureType() != ReplyFailure.TIMEOUT) throw failure
                        delay(20)
                    }
                }
            }
        } finally {
            withContext(NonCancellable) { withTimeout(5_000) { probe.unregister().coAwait() } }
        }
    }

    private fun nodeConfig(index: Int, ports: List<Int>, work: Path) =
        IgniteConfigurator.createConfiguration(JsonObject()
            .put("instanceName", "client-management-cluster-$index-${UUID.randomUUID()}")).apply {
        consistentId = if (index == 0) NODE_A else NODE_B
        localHost = "127.0.0.1"
        workDirectory = work.resolve("node-$index").toString()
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
        discoverySpi = TcpDiscoverySpi().setLocalPort(ports[index]).setLocalPortRange(0).setJoinTimeout(10_000)
            .setIpFinder(TcpDiscoveryVmIpFinder().setAddresses(ports.take(2).map { "127.0.0.1:$it" }))
        communicationSpi = TcpCommunicationSpi().setLocalPort(ports[2 + index]).setLocalPortRange(0)
        dataStorageConfiguration = DataStorageConfiguration().setDefaultDataRegionConfiguration(
            DataRegionConfiguration().setInitialSize(32L * 1024 * 1024).setMaxSize(256L * 1024 * 1024))
    }

    private fun packet(header: Int, body: Buffer): ByteArray {
        check(body.length() < 128)
        return Buffer.buffer().appendByte(header.toByte()).appendByte(body.length().toByte()).appendBuffer(body).bytes
    }

    private fun readPacket(socket: Socket): Pair<Int, ByteArray> {
        val input = DataInputStream(socket.getInputStream())
        val header = input.readUnsignedByte()
        var remaining = 0
        var multiplier = 1
        var lengthByte: Int
        do {
            check(multiplier <= 128 * 128 * 128) { "Invalid MQTT remaining length" }
            lengthByte = input.readUnsignedByte()
            remaining += (lengthByte and 0x7F) * multiplier
            multiplier *= 128
        } while (lengthByte and 0x80 != 0)
        return header to ByteArray(remaining).also(input::readFully)
    }

    private fun administratorToken(): String {
        val encoder = Base64.getUrlEncoder().withoutPadding()
        val header = encoder.encodeToString(JsonObject().put("alg", "HS256").encode().toByteArray(Charsets.UTF_8))
        val claims = JsonObject().put("sub", "admin-id").put("username", "operator")
            .put("iss", "taiyi-mqtt-broker").put("aud", "taiyi-clients")
            .put("exp", System.currentTimeMillis() / 1000 + 3600)
        val payload = encoder.encodeToString(claims.encode().toByteArray(Charsets.UTF_8))
        val input = "$header.$payload"
        val mac = Mac.getInstance("HmacSHA256")
        mac.init(SecretKeySpec(SECRET.toByteArray(Charsets.UTF_8), "HmacSHA256"))
        return "$input.${encoder.encodeToString(mac.doFinal(input.toByteArray(Charsets.UTF_8)))}"
    }

    private fun freePorts(count: Int): List<Int> {
        val sockets = mutableListOf<ServerSocket>()
        return try {
            repeat(count) { sockets += ServerSocket(0) }
            sockets.map { it.localPort }
        } finally {
            sockets.forEach { it.close() }
        }
    }

    private class Fixture(
        val http: WebClient,
        val apiPort: Int,
        val brokerPort: Int,
        val socket: Socket,
        val storageA: IgniteStorageManager,
        val storageB: IgniteStorageManager,
        val managerA: ClientManager,
        val managerB: ClientManager,
        val apiVertx: Vertx,
        val remoteVertx: Vertx,
        val remoteConnectionDeployment: String
    )

    private companion object {
        const val CLIENT_ID = "cross-node-kick-client"
        const val NODE_A = "management-node-A"
        const val NODE_B = "management-node-B"
        const val SECRET = "client-management-cluster-test-secret"
    }
}
