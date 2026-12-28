package com.wind.taiyi.e2e.session

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.SessionTerminationCause
import com.wind.taiyi.storage.SessionWillSpec
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.WillPublicationState
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.delay
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.runInterruptible
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import java.io.ByteArrayOutputStream
import java.io.DataInputStream
import java.io.DataOutputStream
import java.net.ServerSocket
import java.net.Socket
import java.nio.file.Files
import java.nio.file.Path
import java.util.concurrent.atomic.AtomicBoolean

object WillPublicationTestNode {
    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 6)
        val mode = args[0]
        val point = args[1]
        val directory = Path.of(args[2])
        val nonce = args[3]
        val config = SessionProcessTestSupport.configuration(directory.resolve("ignite-work"),
            args[4].toInt(), args[5].toInt(), "will-recovery-process")
        val result = Ignition.start(config).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            val storage = IgniteStorageManager(ignite, CacheConfigurations.fromJson(JsonObject()))
            val owned = storage.ownedSessionStorage
            if (mode == "write") {
                SessionProcessTestSupport.disableCheckpoints(ignite)
                val connected = owned.activate(owned.beginConnect(SessionConnectRequest(
                    "will-process-publisher", "will-recovery-process", storage.nodeBootId, nonce,
                    5, false, 0, SessionWillSpec(JsonPublishMessage(0, 1, false, true,
                        "will/process", "offline-$nonce".toByteArray())))))
                owned.disconnect(connected.owner, cause = SessionTerminationCause.CONNECTION_LOST)
                val closedAt = System.currentTimeMillis() - 2_000
                owned.completeDisconnection(connected.owner, closedAt)
                val willId = requireNotNull(connected.snapshot.willId)
                val publication = if (point == "IN_FLIGHT") owned.openMaintenance().use {
                    it.claimDuePublications(System.currentTimeMillis(), 64, 1, 10_000).items.single()
                } else null
                val provenance = JsonObject().put("owner", SessionOwnerJson.encode(connected.owner))
                    .put("willId", willId).put("leaseUntilMillis", publication?.leaseUntilMillis)
                SessionProcessTestSupport.publish(directory.resolve("publication.json"), provenance)
                SessionProcessTestSupport.awaitKill(directory, point, nonce, provenance)
            }
            val source = JsonObject(Files.readString(directory.resolve("publication.json")))
            val owner = SessionOwnerJson.decode(source.getJsonObject("owner"))
            val willId = source.getString("willId")
            check(owned.getWill(owner, willId)?.publicationState?.name == point) { "Committed Will state was not recovered" }
            val payload = receive(storage, nonce, source)
            check(owned.getWill(owner, willId)?.publicationState == WillPublicationState.COMPLETED)
            JsonObject().put("pid", ProcessHandle.current().pid()).put("nonce", nonce).put("point", point)
                .put("state", "COMPLETED").put("receivedPayload", payload)
                .put("walMode", config.dataStorageConfiguration.walMode.name)
        }
        SessionProcessTestSupport.publish(directory.resolve("recovered.json"), result)
    }

    private fun receive(native: StorageManager, nonce: String, source: JsonObject): String = runBlocking {
        val admission = AtomicBoolean(false)
        val observed = object : OwnedSessionStorage by native.ownedSessionStorage {
            override fun openMaintenance(): SessionMaintenance {
                val actual = native.ownedSessionStorage.openMaintenance()
                return object : SessionMaintenance by actual {
                    override fun claimDuePublications(nowMillis: Long, maxScanned: Int, maxItems: Int,
                        leaseMillis: Long): com.wind.taiyi.storage.PublicationClaimBatch =
                        if (admission.get()) actual.claimDuePublications(nowMillis, maxScanned, maxItems, leaseMillis)
                        else com.wind.taiyi.storage.PublicationClaimBatch(emptyList(), 0, false)
                }
            }
        }
        val storage = object : StorageManager by native {
            override val ownedSessionStorage: OwnedSessionStorage = observed
        }
        val port = ServerSocket(0).use { it.localPort }
        val config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject().put("allowAnonymous", true)
            .put("checkAuthorization", false).put("tcp", JsonObject().put("host", "127.0.0.1").put("port", port))
            .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", ServerSocket(0).use { it.localPort }))))
        Application.config = config
        Application.storageManager = storage
        Application.nodeId = "will-recovery-process"
        Application.clientManager = ClientManager(config.mqtt)
        Application.subTreeManager = SubscriptionTreeManager(storage)
        Application.handlerRegistry = HandlerRegistry()
        Application.shardKeyGenerator = ShardingKeyGenerator()
        Application.isCluster = false
        Application.isSharding = false
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(2).setWorkerPoolSize(4))
        val deployments = mutableListOf<String>()
        var primaryFailure: Throwable? = null
        try {
            vertx.configureBlockingTasks(4, 16)
            deployments += vertx.deployVerticle(SessionMaintainVerticle(Application.clientManager, storage, Application.nodeId)).coAwait()
            deployments += vertx.deployVerticle(ConnectionVerticle()).coAwait()
            runInterruptible(Dispatchers.IO) {
                Socket("127.0.0.1", port).use { peer ->
                    peer.soTimeout = 20_000
                    write(peer, 0x10, bytes { writeUTF("MQTT"); writeByte(4); writeByte(2); writeShort(30); writeUTF("subscriber-$nonce") })
                    val connack = read(peer)
                    check(connack.first == 0x20 && connack.second.contentEquals(byteArrayOf(0, 0))) {
                        "Subscriber did not receive a successful fresh-session CONNACK"
                    }
                    write(peer, 0x82, bytes { writeShort(7); writeUTF("will/process"); writeByte(1) })
                    val suback = read(peer)
                    check(suback.first == 0x90 && suback.second.contentEquals(byteArrayOf(0, 7, 1))) {
                        "Subscriber did not receive a matching QoS 1 SUBACK"
                    }
                    admission.set(true)
                    val (header, body) = read(peer)
                    check(header and 0xF6 == 0x32) { "Recovered Will was not delivered as QoS 1 PUBLISH" }
                    val input = DataInputStream(body.inputStream())
                    check(input.readUTF() == "will/process")
                    val packetId = input.readUnsignedShort()
                    val received = String(input.readAllBytes(), Charsets.UTF_8)
                    check(received == "offline-$nonce")
                    write(peer, 0x40, bytes { writeShort(packetId) })
                    write(peer, 0xE0, byteArrayOf())
                    received
                }
            }.also {
                val owner = SessionOwnerJson.decode(source.getJsonObject("owner"))
                withTimeout(10_000) {
                    while (runInterruptible(Dispatchers.IO) {
                            storage.ownedSessionStorage.getWill(owner, source.getString("willId"))?.publicationState
                        } != WillPublicationState.COMPLETED) delay(25)
                }
            }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                deployments.asReversed().forEach { deployment ->
                    runCatching { vertx.undeploy(deployment).coAwait() }.onFailure { failures.add(it) }
                }
                runCatching { vertx.close().coAwait() }.onFailure { failures.add(it) }
                if (failures.isNotEmpty()) {
                    val cleanup = IllegalStateException("Will recovery broker cleanup failed", failures.first())
                    failures.drop(1).forEach { cleanup.addSuppressed(it) }
                    primaryFailure?.addSuppressed(cleanup) ?: throw cleanup
                }
            }
        }
    }

    private fun bytes(block: DataOutputStream.() -> Unit): ByteArray = ByteArrayOutputStream().also {
        DataOutputStream(it).use(block)
    }.toByteArray()

    private fun write(peer: Socket, header: Int, body: ByteArray) {
        require(body.size < 128)
        peer.getOutputStream().apply { write(header); write(body.size); write(body); flush() }
    }

    private fun read(peer: Socket): Pair<Int, ByteArray> {
        val input = DataInputStream(peer.getInputStream())
        val header = input.readUnsignedByte()
        val size = input.readUnsignedByte()
        check(size < 128)
        return header to ByteArray(size).also { input.readFully(it) }
    }
}
