package com.wind.taiyi.verticles

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.storage.LoginAuthRecord
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.api.ApiServerVerticle
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.http.PoolOptions
import io.vertx.core.json.JsonObject
import io.vertx.ext.web.client.WebClient
import io.vertx.ext.web.client.WebClientOptions
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.async
import kotlinx.coroutines.awaitAll
import kotlinx.coroutines.delay
import kotlinx.coroutines.job
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.selects.select
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteException
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Assertions.fail
import org.junit.jupiter.api.Test
import java.io.DataInputStream
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.Socket
import java.nio.file.Files
import java.nio.file.Path
import java.util.Base64
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import javax.crypto.Mac
import javax.crypto.spec.SecretKeySpec

class ClientManagementBrokerTest {
    @Test
    fun `HTTP kick waits for the real broker final session write before returning success`() = runBlocking<Unit> {
        withBroker {
            val expectedOwner = requireNotNull(runtime.sessionOwner)
            gate.enabled.set(true)

            val response = async { kick() }
            withTimeout(10_000) {
                select<Unit> {
                    gate.entered.onAwait { }
                    response.onAwait { premature ->
                        assertEquals(200, premature.statusCode(), "The live broker must handle the kick request")
                        fail<Unit>("HTTP succeeded before the final native Ignite session write was entered")
                    }
                }
            }
            assertNull(withTimeoutOrNull(200) { response.await() },
                "HTTP must remain pending while the native Ignite session write is blocked")

            gate.release.countDown()
            assertEquals(200, withTimeout(10_000) { response.await() }.statusCode())
            withTimeout(10_000) {
                assertEquals(-1, runInterruptible(Dispatchers.IO) { socket.getInputStream().read() },
                    "A successful kick must have closed the TCP connection")
            }
            assertNull(manager.getClient(CLIENT_ID))
            assertTrue(runtime.clientScope.coroutineContext.job.isCompleted,
                "The client actor and its owned work must have finished")
            withTimeout(10_000) {
                runInterruptible(Dispatchers.IO) {
                    val offline = requireNotNull(storage.clientStorage.getClient(CLIENT_ID))
                    assertFalse(offline.isConnected)
                    val leftAt = requireNotNull(offline.lastLeavedAt)
                    assertTrue(leftAt >= offline.lastLoginAt)
                    assertEquals(expectedOwner, offline.sessionOwner)
                    assertTrue(offline.lastLoginAt >= connectionStartedAt)
                    assertEquals(listOf(TOPIC_FILTER),
                        storage.subscriptionStorage.getSubscriptionsByClient(CLIENT_ID).map { it.topicFilter })
                }
            }
            assertFinalSessionMetadata()
        }
    }

    @Test
    fun `HTTP status follows a real MQTT client from online to offline after kick`() = runBlocking<Unit> {
        withBroker {
            val online = status()
            assertEquals(200, online.statusCode())
            assertEquals(CLIENT_ID, online.bodyAsJsonObject().getString("clientId"))
            assertTrue(online.bodyAsJsonObject().getBoolean("online"))

            assertEquals(200, kick().statusCode())

            val offline = status()
            assertEquals(200, offline.statusCode())
            assertEquals(CLIENT_ID, offline.bodyAsJsonObject().getString("clientId"))
            assertFalse(offline.bodyAsJsonObject().getBoolean("online"))
            withTimeout(10_000) {
                runInterruptible(Dispatchers.IO) {
                    assertFalse(requireNotNull(storage.clientStorage.getClient(CLIENT_ID)).isConnected)
                }
            }
        }
    }

    @Test
    fun `HTTP bounded management waiters reject saturation until physical termination finishes and then recover`() = runBlocking<Unit> {
        withBroker {
            gate.enabled.set(true)
            val allRequests = List(40) { async { kick() } }
            val requests = allRequests.toMutableList()
            var primaryFailure: Throwable? = null
            try {
                // Independent public oracle: 32 admitted waiters, plus eight immediately rejected requests.
                repeat(8) {
                    val completedIndex = withTimeout(10_000) {
                        select<Int> {
                            requests.forEachIndexed { index, response ->
                                response.onAwait { rejected ->
                                    assertEquals(503, rejected.statusCode(),
                                        "Excess management requests must fail instead of joining an unbounded wait")
                                    assertFalse(rejected.bodyAsJsonObject().getBoolean("success"))
                                    index
                                }
                            }
                        }
                    }
                    requests.removeAt(completedIndex)
                }
                withTimeout(10_000) { gate.entered.await() }
                assertTrue(requests.all { !it.isCompleted }, "All 32 admitted requests must still await the blocked write")
                requests.forEach { response ->
                    assertEquals(504, withTimeout(10_000) { response.await() }.statusCode())
                }

                // HTTP expiry ends the caller's wait, while the 32 physical termination waiters still own their slots.
                val stillSaturated = kick()
                assertEquals(503, stillSaturated.statusCode())
                assertFalse(stillSaturated.bodyAsJsonObject().getBoolean("success"))
                assertFalse(runtime.clientScope.coroutineContext.job.isCompleted)

                gate.release.countDown()
                withTimeout(10_000) { runtime.clientScope.coroutineContext.job.join() }
                Socket().use { recovered ->
                    withTimeout(10_000) {
                        runInterruptible(Dispatchers.IO) { connectPersistentClient(recovered, tcpPort) }
                        while (!runInterruptible(Dispatchers.IO) {
                            storage.clientStorage.getClient(CLIENT_ID)?.isConnected == true
                        }) delay(10)
                    }
                    assertEquals(200, kick().statusCode(), "Completed physical work must release management capacity")
                }
            } catch (failure: Throwable) {
                primaryFailure = failure
                throw failure
            } finally {
                gate.release.countDown()
                val cleanupFailures = mutableListOf<Throwable>()
                withContext(NonCancellable) {
                    runCatching {
                        withTimeout(15_000) {
                            allRequests.forEach { response ->
                                runCatching { response.await() }.onFailure { cleanupFailures.add(it) }
                            }
                        }
                    }.onFailure { cleanupFailures.add(it) }
                }
                val primary = primaryFailure
                if (primary != null) {
                    cleanupFailures.filter { it !== primary }.forEach(primary::addSuppressed)
                } else if (cleanupFailures.isNotEmpty()) {
                    throw IllegalStateException("Management request cleanup failed", cleanupFailures.first()).apply {
                        cleanupFailures.drop(1).forEach { addSuppressed(it) }
                    }
                }
            }
        }
    }

    @Test
    fun `HTTP kick retains a failed final snapshot for an explicit successful retry`() = runBlocking<Unit> {
        withBroker {
            gate.failNextWrite.set(true)

            val failed = kick()

            assertEquals(500, failed.statusCode())
            assertFalse(failed.bodyAsJsonObject().getBoolean("success"))
            assertEquals(1, gate.failedWrites.get())
            assertTrue(manager.getClient(CLIENT_ID) === runtime)
            assertFalse(runtime.clientScope.coroutineContext.job.isCompleted)
            assertFalse(runtime.isConnected())
            assertTrue(runInterruptible(Dispatchers.IO) {
                requireNotNull(storage.clientStorage.getClient(CLIENT_ID)).isConnected
            }, "Failed final transaction must preserve the active storage owner")
            assertEquals(200, kick().statusCode(), "A sealed owner must remain retryable through HTTP")
            assertTerminatedAndOffline()
            assertFinalSessionMetadata()
        }
    }

    @Test
    fun `undeploy waits for a blocked management termination and never returns late HTTP success`() = runBlocking<Unit> {
        withBroker {
            kotlinx.coroutines.coroutineScope {
                try {
                    gate.enabled.set(true)
                    val response = async { kick() }
                    withTimeout(10_000) { gate.entered.await() }

                    val maintenance = runInterruptible(Dispatchers.IO) {
                        storage.ownedSessionStorage.openMaintenance().use { it.step(1, 1, 1) }
                    }
                    assertEquals(1, maintenance.examinedHeaders)
                    assertEquals(0, maintenance.compensatedOwners,
                        "Maintenance must preserve the current live local owner")
                    assertTrue(runInterruptible(Dispatchers.IO) {
                        requireNotNull(storage.clientStorage.getClient(CLIENT_ID)).isConnected
                    }, "The blocked final write must leave the live local owner online in storage")

                    val stopping = async { withTimeout(10_000) { vertx.undeploy(ownerDeployment).coAwait() } }
                    assertNull(withTimeoutOrNull(200) { stopping.await() },
                        "Undeploy must retain ownership of the blocked physical session write")
                    val managementStatus = status()
                    assertEquals(503, managementStatus.statusCode(), "Stopping must unregister management consumers before draining")
                    assertFalse(runtime.clientScope.coroutineContext.job.isCompleted)

                    gate.release.countDown()
                    withTimeout(10_000) { stopping.await() }
                    val cancelled = withTimeout(10_000) { response.await() }
                    assertEquals(503, cancelled.statusCode())
                    assertFalse(cancelled.bodyAsJsonObject().getBoolean("success"))
                    assertTerminatedAndOffline()
                    assertFinalSessionMetadata()
                } finally {
                    gate.release.countDown()
                }
            }
        }
    }

    @Test
    fun `shared manager consumers use the original owner fallback after the real client scope is cancelled`() = runBlocking<Unit> {
        withBroker {
            deploySecondConnection()
            runtime.cancelScope()
            withTimeout(10_000) { runtime.clientScope.coroutineContext.job.join() }
            assertEquals(SUBSCRIPTION_ID, runtime.getSubscriptionId(TOPIC_FILTER))
            gate.enabled.set(true)

            // Two requests visit both consumers while the original connection deployment remains alive.
            val responses = List(2) { async { kick() } }
            withTimeout(10_000) { gate.entered.await() }
            assertNull(withTimeoutOrNull(200) { responses.awaitAll() })
            gate.release.countDown()

            withTimeout(10_000) { responses.awaitAll() }.forEach { assertEquals(200, it.statusCode()) }
            assertTrue(ownerDeployment in vertx.deploymentIDs())
            assertTerminatedAndOffline()
            assertFinalSessionMetadata()
        }
    }

    @Test
    fun `stopping an empty shared manager deployment preserves another deployments real client`() = runBlocking<Unit> {
        withBroker {
            val emptyDeployment = deploySecondConnection()

            withTimeout(10_000) { vertx.undeploy(emptyDeployment).coAwait() }

            assertTrue(manager.getClient(CLIENT_ID) === runtime)
            assertTrue(runtime.isConnected())
            assertTrue(ownerDeployment in vertx.deploymentIDs())
            val online = status()
            assertEquals(200, online.statusCode())
            assertTrue(online.bodyAsJsonObject().getBoolean("online"))
            assertEquals(200, kick().statusCode())
            assertTerminatedAndOffline()
            assertFinalSessionMetadata()
        }
    }

    @Test
    fun `HTTP kick retries a failed physical close commit even when the stored owner is offline`() = runBlocking<Unit> {
        withBroker {
            gate.failNextCompletion.set(true)
            val owner = requireNotNull(runtime.sessionOwner)

            val failed = kick()

            assertEquals(500, failed.statusCode())
            assertFalse(failed.bodyAsJsonObject().getBoolean("success"))
            assertTrue(manager.getClient(CLIENT_ID) === runtime)
            assertFalse(runtime.clientScope.coroutineContext.job.isCompleted)
            runInterruptible(Dispatchers.IO) {
                assertFalse(requireNotNull(storage.clientStorage.getClient(CLIENT_ID)).isConnected)
                assertFalse(storage.ownedSessionStorage.hasCompletedDisconnection(owner))
            }
            assertEquals(200, kick().statusCode(), "Offline projection must not prevent the exact owner from retrying")
            assertTerminatedAndOffline()
            assertTrue(runInterruptible(Dispatchers.IO) {
                storage.ownedSessionStorage.hasCompletedDisconnection(owner)
            })
            assertFinalSessionMetadata()
        }
    }

    @Test
    fun `a stale storage writer cannot change the current owner before an HTTP kick`() = runBlocking<Unit> {
        withBroker {
            val owner = requireNotNull(runtime.sessionOwner)
            val current = requireNotNull(runInterruptible(Dispatchers.IO) { storage.clientStorage.getClient(CLIENT_ID) })
            val failure = runInterruptible(Dispatchers.IO) {
                runCatching {
                    storage.ownedSessionStorage.updateClient(owner.copy(connectionId = "stale-connection"),
                        current.copy(isConnected = false))
                }.exceptionOrNull()
            }
            assertTrue(failure is com.wind.taiyi.storage.StaleSessionOwnerException)
            assertEquals(200, status().statusCode())
            assertTrue(status().bodyAsJsonObject().getBoolean("online"))
            assertTrue(runtime.isConnected())

            assertEquals(200, kick().statusCode())
            assertTerminatedAndOffline()
            assertFinalSessionMetadata()
        }
    }

    private class Broker(
        val vertx: Vertx,
        val ownerDeployment: String,
        val http: WebClient,
        val apiPort: Int,
        val tcpPort: Int,
        val socket: Socket,
        val storage: StorageManager,
        val manager: ClientManager,
        val gate: SessionWriteGate,
        val runtime: MqttClient,
        val connectionStartedAt: Long
    )

    private suspend fun Broker.kick() = withTimeout(10_000) {
        http.post(apiPort, "127.0.0.1", "/api/user/$CLIENT_ID/kick")
            .timeout(10_000).putHeader("Authorization", "Bearer ${administratorToken()}").send().coAwait()
    }

    private suspend fun Broker.status() = withTimeout(10_000) {
        http.get(apiPort, "127.0.0.1", "/api/user/$CLIENT_ID/status")
            .timeout(10_000).putHeader("Authorization", "Bearer ${administratorToken()}").send().coAwait()
    }

    private suspend fun Broker.deploySecondConnection(): String {
        val previousConfig = Application.config
        try {
            Application.config = previousConfig.copy(mqtt = previousConfig.mqtt.copy(
                tcp = previousConfig.mqtt.tcp.copy(port = freePort()),
                websocket = previousConfig.mqtt.websocket.copy(port = freePort())))
            return withTimeout(10_000) { vertx.deployVerticle(ConnectionVerticle()).coAwait() }
        } finally {
            Application.config = previousConfig
        }
    }

    private suspend fun Broker.assertTerminatedAndOffline() = withTimeout(10_000) {
        runtime.clientScope.coroutineContext.job.join()
        assertNull(manager.getClient(CLIENT_ID))
        assertEquals(-1, runInterruptible(Dispatchers.IO) { socket.getInputStream().read() })
        runInterruptible(Dispatchers.IO) {
            assertFalse(requireNotNull(storage.clientStorage.getClient(CLIENT_ID)).isConnected)
        }
    }

    private suspend fun Broker.assertFinalSessionMetadata() = withTimeout(10_000) {
        runInterruptible(Dispatchers.IO) {
            val previous = requireNotNull(runtime.sessionOwner)
            val claim = storage.ownedSessionStorage.beginConnect(SessionConnectRequest(
                CLIENT_ID, previous.nodeId, storage.nodeBootId, UUID.randomUUID().toString(),
                5, false, 60))
            val restored = storage.ownedSessionStorage.activate(claim)
            assertTrue(restored.sessionPresent)
            assertEquals(previous.sessionId, restored.owner.sessionId)
            assertEquals(listOf(TOPIC_FILTER), restored.snapshot.subscriptions.map { it.topicFilter })
            assertEquals(SUBSCRIPTION_ID, restored.snapshot.subscriptions.single().subscriptionIdentifier)
            assertTrue(restored.snapshot.receipts.isEmpty())
            assertTrue(restored.snapshot.outbound.isEmpty())
            assertTrue(runtime.session.topicAlias.isEmpty())
        }
    }

    private suspend fun withBroker(test: suspend Broker.() -> Unit) {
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
        val work = Files.createTempDirectory("taiyi-client-management-")
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(8))
        vertx.configureBlockingTasks(maxConcurrent = 8, maxQueued = 128)
        val http: WebClient = WebClient.create(vertx, WebClientOptions(),
            PoolOptions().setHttp1MaxSize(64).setMaxWaitQueueSize(64))
        val gate = SessionWriteGate()
        var node: Ignite? = null
        val socket = Socket()
        try {
            Application.nodeId = NODE_ID
            val startedNode = withTimeout(30_000) {
                runInterruptible(Dispatchers.IO) { Ignition.start(nodeConfig(work)) }
            }
            node = startedNode
            val storage = withTimeout(30_000) {
                runInterruptible(Dispatchers.IO) {
                    val real = IgniteStorageManager(startedNode, CacheConfigurations.fromJson(JsonObject()))
                    object : StorageManager by real {
                        override val ownedSessionStorage = gate.wrap(real.ownedSessionStorage)
                    }
                }
            }
            val tcpPort = freePort()
            val apiPort = freePort()
            val configuration = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject()
                .put("allowAnonymous", true).put("checkAuthorization", false)
                .put("maxConnections", 4).put("connectionTimeout", 10_000)
                .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", tcpPort))
                .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", freePort()))))
            val manager = ClientManager(configuration.mqtt)
            Application.config = configuration
            Application.storageManager = storage
            Application.clientManager = manager
            Application.subTreeManager = SubscriptionTreeManager(storage)
            Application.handlerRegistry = HandlerRegistry()
            Application.shardKeyGenerator = ShardingKeyGenerator()
            Application.nodeId = NODE_ID
            Application.metricsCollector = null
            Application.isCluster = false
            Application.isSharding = false
            val ownerDeployment = withTimeout(10_000) {
                runInterruptible(Dispatchers.IO) {
                    storage.loginAuthStorage.saveUser(LoginAuthRecord(
                        username = "operator", password = "unused", id = "admin-id", roles = setOf("admin")))
                }
                vertx.deployVerticle(SessionMaintainVerticle(manager, storage)).coAwait()
                val connection = vertx.deployVerticle(ConnectionVerticle()).coAwait()
                vertx.deployVerticle(ApiServerVerticle(), DeploymentOptions().setConfig(JsonObject()
                    .put("port", apiPort).put("jwt", JsonObject().put("secret", SECRET)))).coAwait()
                connection
            }

            // MQTT 5 with clean start disabled and a nonzero session expiry.
            val connectionStartedAt = System.currentTimeMillis()
            withTimeout(10_000) {
                runInterruptible(Dispatchers.IO) {
                    connectPersistentClient(socket, tcpPort)

                    // The subscription identifier becomes observable in the final session snapshot.
                    val subscribe = Buffer.buffer().appendShort(1).appendByte(2).appendByte(0x0B)
                        .appendByte(SUBSCRIPTION_ID.toByte()).appendShort(TOPIC_FILTER.length.toShort())
                        .appendString(TOPIC_FILTER).appendByte(1)
                    socket.getOutputStream().write(packet(0x82, subscribe))
                    val (ackType, acknowledgement) = readPacket(socket)
                    assertEquals(0x90, ackType)
                    assertEquals(1, acknowledgement.last().toInt(), "SUBACK must grant QoS 1")
                }
            }
            val runtime = requireNotNull(manager.getClient(CLIENT_ID))
            assertFalse(runtime.cleanSession)
            assertEquals(SUBSCRIPTION_ID, runtime.getSubscriptionId(TOPIC_FILTER))
            withTimeout(10_000) {
                while (!runInterruptible(Dispatchers.IO) {
                    storage.clientStorage.getClient(CLIENT_ID)?.isConnected == true
                }) delay(10)
                assertEquals(SUBSCRIPTION_ID, runInterruptible(Dispatchers.IO) {
                    storage.ownedSessionStorage.snapshot(requireNotNull(runtime.sessionOwner))
                        .subscriptions.single().subscriptionIdentifier
                }, "SUBACK must follow the owner-fenced subscription transaction")
            }
            Broker(vertx, ownerDeployment, http, apiPort, tcpPort, socket, storage, manager, gate, runtime, connectionStartedAt).test()
        } finally {
            try {
                withContext(NonCancellable) {
                    gate.release.countDown()
                    val failures = mutableListOf<Throwable>()
                    suspend fun finish(action: suspend () -> Unit) {
                        runCatching { withTimeout(15_000) { action() } }.onFailure { failures.add(it) }
                    }
                    finish { socket.close() }
                    finish { http.close() }
                    finish { vertx.close().coAwait() }
                    finish { runInterruptible(Dispatchers.IO) { node?.close() } }
                    finish { runInterruptible(Dispatchers.IO) { check(work.toFile().deleteRecursively()) } }
                    if (failures.isNotEmpty()) throw IllegalStateException("Broker test cleanup failed", failures.first()).apply {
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

    /** Gate only public storage operations; every successful operation uses real Ignite transactions. */
    private class SessionWriteGate {
        val enabled = AtomicBoolean(false)
        val failNextWrite = AtomicBoolean(false)
        val failNextCompletion = AtomicBoolean(false)
        val failedWrites = AtomicInteger(0)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)

        fun wrap(real: OwnedSessionStorage): OwnedSessionStorage = object : OwnedSessionStorage by real {
            override fun disconnect(owner: SessionOwner, finalOutbound: List<InflightMessage>?,
                                    cause: SessionTerminationCause, expiryIntervalSeconds: Long?) {
                if (failNextWrite.compareAndSet(true, false)) {
                    failedWrites.incrementAndGet()
                    throw IgniteException("Injected final session transaction failure")
                }
                if (enabled.get()) {
                    entered.complete(Unit)
                    check(release.await(20, TimeUnit.SECONDS)) { "Session transaction gate was not released" }
                }
                real.disconnect(owner, finalOutbound, cause, expiryIntervalSeconds)
            }

            override fun completeDisconnection(owner: SessionOwner, closedAtMillis: Long?) {
                if (failNextCompletion.compareAndSet(true, false)) {
                    throw IgniteException("Injected physical close commit failure")
                }
                real.completeDisconnection(owner, closedAtMillis)
            }
        }
    }

    private fun nodeConfig(work: Path): IgniteConfiguration = IgniteConfiguration().apply {
        igniteInstanceName = "client-management-${UUID.randomUUID()}"
        consistentId = NODE_ID
        userAttributes = mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION)
        localHost = "127.0.0.1"
        workDirectory = work.toString()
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
        val discoveryPort = freePort()
        discoverySpi = TcpDiscoverySpi().setLocalPort(discoveryPort).setLocalPortRange(0).setJoinTimeout(10_000)
            .setIpFinder(TcpDiscoveryVmIpFinder().setAddresses(listOf("127.0.0.1:$discoveryPort")))
        communicationSpi = TcpCommunicationSpi().setLocalPort(freePort()).setLocalPortRange(0)
        dataStorageConfiguration = DataStorageConfiguration().setDefaultDataRegionConfiguration(
            DataRegionConfiguration().setInitialSize(32L * 1024 * 1024).setMaxSize(256L * 1024 * 1024))
    }

    private fun packet(header: Int, body: Buffer): ByteArray {
        check(body.length() < 128)
        return Buffer.buffer().appendByte(header.toByte()).appendByte(body.length().toByte()).appendBuffer(body).bytes
    }

    private fun connectPersistentClient(socket: Socket, tcpPort: Int) {
        socket.soTimeout = 5_000
        socket.connect(InetSocketAddress("127.0.0.1", tcpPort), 5_000)
        val connect = Buffer.buffer().appendShort(4).appendString("MQTT")
            .appendByte(5).appendByte(0).appendShort(60)
            .appendByte(5).appendByte(0x11).appendInt(60)
            .appendShort(CLIENT_ID.length.toShort()).appendString(CLIENT_ID)
        socket.getOutputStream().write(packet(0x10, connect))
        val (type, body) = readPacket(socket)
        assertEquals(0x20, type)
        assertEquals(0, body[1].toInt(), "The real broker must accept CONNECT")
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
        val body = ByteArray(remaining)
        input.readFully(body)
        return header to body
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

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }

    private companion object {
        const val NODE_ID = "client-management-broker-test"
        const val CLIENT_ID = "persistent-kick-client"
        const val TOPIC_FILTER = "kick/snapshot/#"
        const val SUBSCRIPTION_ID = 23
        const val SECRET = "client-management-broker-test-secret"
    }
}
