package com.wind.taiyi.e2e.session

import com.wind.taiyi.Application
import com.wind.taiyi.chain.ChainContext
import com.wind.taiyi.chain.DurablePublishContext
import com.wind.taiyi.chain.DurablePublishHandler
import com.wind.taiyi.chain.HandlerPosition
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.codec.SessionOwnerJson
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.DurablePublishHandlerRef
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.InboundQos2State
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.PublicationClaimBatch
import com.wind.taiyi.storage.ReleasedPublication
import com.wind.taiyi.storage.SessionMaintenance
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.utils.configureBlockingTasks
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import com.wind.taiyi.verticles.transport.ConnectionVerticle
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttPublishMessage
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
import java.net.SocketTimeoutException
import java.nio.file.Files
import java.nio.file.Path
import java.util.Base64
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

/** Native commit gates surround a real TCP publisher; recovery uses a new JVM and the same disk. */
object Qos2PublicationTestNode {
    enum class KillPoint(val committed: Boolean) {
        BEFORE_COMMIT(false), AFTER_COMMIT_BEFORE_RETURN(true)
    }

    const val CLIENT_ID = "qos2-process-publisher"
    const val TOPIC = "qos2/process"
    const val CONTENT_TYPE = "application/x-qos2"
    const val HANDLER_ID = "qos2-wal-metadata"
    const val HANDLER_VERSION = 1
    private const val NODE_ID = "qos2-recovery-process"
    private const val PACKET_ID = 42
    private const val FOLLOWING_PACKET_ID = 43

    fun payload(nonce: String): ByteArray = "qos2-wal-$nonce".toByteArray() + byteArrayOf(0, -1, 42)
    fun followingPayload(nonce: String): ByteArray = payload(nonce) + byteArrayOf(43)

    fun publicationMetadata(nonce: String): JsonObject = JsonObject()
        .put("source", JsonObject().put("tenant", "tenant-$nonce").put("clientId", CLIENT_ID))
        .put("labels", JsonArray().add("original").add(false).add(null).add(JsonObject().put("sequence", 42)))
        .put("protocol", 5)

    fun followingMetadata(nonce: String): JsonObject = publicationMetadata(nonce).put("publication", "following")

    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 6) { "Expected mode, kill point, directory, nonce and two ports" }
        val mode = args[0]
        require(mode == "write" || mode == "recover")
        val point = KillPoint.valueOf(args[1])
        val directory = Path.of(args[2])
        val nonce = args[3]
        val configuration = SessionProcessTestSupport.configuration(directory.resolve("ignite-work"),
            args[4].toInt(), args[5].toInt(), NODE_ID)
        val result = Ignition.start(configuration).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            val releaseThread = ThreadLocal.withInitial { false }
            val commitReached = CountDownLatch(1)
            val networkVerified = CountDownLatch(1)
            val source = AtomicReference<JsonObject>()
            val gate = {
                if (releaseThread.get()) {
                    commitReached.countDown()
                    check(networkVerified.await(10, TimeUnit.SECONDS)) { "The TCP publisher did not verify its held PUBCOMP" }
                    SessionProcessTestSupport.awaitKill(directory, point.name, nonce,
                        requireNotNull(source.get()).copy().put("pubrecReceived", true).put("pubcompReceived", false))
                }
            }
            val instrumented = if (mode == "recover") ignite else when (point) {
                KillPoint.BEFORE_COMMIT -> SessionProcessTestSupport.atCommit(ignite, before = gate)
                KillPoint.AFTER_COMMIT_BEFORE_RETURN -> SessionProcessTestSupport.atCommit(ignite, after = gate)
            }
            val native = IgniteStorageManager(instrumented, CacheConfigurations.fromJson(JsonObject()))
            if (mode == "write") SessionProcessTestSupport.disableCheckpoints(ignite)
            val dispatchAllowed = AtomicBoolean(false)
            val released = CopyOnWriteArrayList<ReleasedPublication>()
            val claimed = CopyOnWriteArrayList<DurablePublication>()
            val completed = CopyOnWriteArrayList<DurablePublication>()
            val admissionCalls = AtomicInteger()
            val handlerCalls = CopyOnWriteArrayList<JsonObject>()
            val registry = handlerRegistry(mode, nonce, admissionCalls, handlerCalls)
            val owned = native.ownedSessionStorage
            val observed = object : OwnedSessionStorage by owned {
                override fun releaseInboundQos2(owner: SessionOwner, packetId: Int,
                    expectedExchangeId: UUID?): ReleasedPublication? {
                    if (mode == "write" && owner.clientId == CLIENT_ID && packetId == PACKET_ID) releaseThread.set(true)
                    return try {
                        owned.releaseInboundQos2(owner, packetId, expectedExchangeId).also { if (it != null) released += it }
                    } finally {
                        releaseThread.remove()
                    }
                }

                override fun openMaintenance(): SessionMaintenance {
                    val actual = owned.openMaintenance()
                    return object : SessionMaintenance by actual {
                        override fun claimDuePublications(nowMillis: Long, maxScanned: Int, maxItems: Int,
                            leaseMillis: Long): PublicationClaimBatch = if (!dispatchAllowed.get()) {
                            PublicationClaimBatch(emptyList(), 0, false)
                        } else {
                            actual.claimDuePublications(nowMillis, maxScanned, maxItems, leaseMillis)
                                .also { claimed.addAll(it.items) }
                        }
                    }
                }

                override fun completePublication(publication: DurablePublication, completedAtMillis: Long): Boolean =
                    owned.completePublication(publication, completedAtMillis).also { if (it) completed += publication }
            }
            val storage = object : StorageManager by native {
                override val ownedSessionStorage: OwnedSessionStorage = observed
            }
            runBlocking {
                withBroker(storage, native, registry) { port, peers ->
                    if (mode == "write") {
                        val publisher = runInterruptible(Dispatchers.IO) { connect(port, CLIENT_ID, clean = false, peers).first }
                        runInterruptible(Dispatchers.IO) {
                            write(publisher, 0x34, bytes {
                                writeUTF(TOPIC)
                                writeShort(PACKET_ID)
                                val properties = bytes { writeByte(3); writeUTF(CONTENT_TYPE) }
                                writeByte(properties.size)
                                write(properties)
                                write(payload(nonce))
                            })
                            expectAcknowledgement(publisher, 0x50, PACKET_ID)
                            val owner = requireNotNull(owned.getClient(CLIENT_ID)?.sessionOwner)
                            val receipt = requireNotNull(owned.getInboundQos2Receipt(owner, PACKET_ID))
                            check(receipt.state == InboundQos2State.WAITING)
                            val extensions = requireNotNull(receipt.extensions)
                            check(extensions.schemaVersion == 1 && extensions.metadata() == publicationMetadata(nonce))
                            check(extensions.handlers == listOf(DurablePublishHandlerRef(HANDLER_ID, HANDLER_VERSION)))
                            check(admissionCalls.get() == 1 && handlerCalls.isEmpty()) {
                                "Admission must run once before PUBREC; durable effects must await release"
                            }
                            val provenance = JsonObject().put("owner", SessionOwnerJson.encode(owner))
                                .put("exchangeId", receipt.exchangeId.toString()).put("receivedAtMillis", receipt.receivedAtMillis)
                                .put("metadata", extensions.metadata()).put("handlers", handlerPlan(extensions))
                                .put("admissionCalls", admissionCalls.get())
                            write(publisher, 0x34, bytes {
                                writeUTF(TOPIC)
                                writeShort(FOLLOWING_PACKET_ID)
                                val properties = bytes { writeByte(3); writeUTF(CONTENT_TYPE) }
                                writeByte(properties.size)
                                write(properties)
                                write(followingPayload(nonce))
                            })
                            expectAcknowledgement(publisher, 0x50, FOLLOWING_PACKET_ID)
                            val following = requireNotNull(owned.getInboundQos2Receipt(owner, FOLLOWING_PACKET_ID))
                            val followingExtensions = requireNotNull(following.extensions)
                            check(following.state == InboundQos2State.WAITING && following.exchangeId != receipt.exchangeId)
                            check(followingExtensions.metadata() == followingMetadata(nonce))
                            check(followingExtensions.handlers == extensions.handlers)
                            write(publisher, 0x62, bytes { writeShort(FOLLOWING_PACKET_ID) })
                            expectAcknowledgement(publisher, 0x70, FOLLOWING_PACKET_ID)
                            check(owned.getInboundQos2Receipt(owner, FOLLOWING_PACKET_ID)?.state == InboundQos2State.RELEASED)
                            check(admissionCalls.get() == 2 && handlerCalls.isEmpty())
                            provenance.put("following", JsonObject()
                                .put("exchangeId", following.exchangeId.toString()).put("receivedAtMillis", following.receivedAtMillis)
                                .put("metadata", followingExtensions.metadata()).put("handlers", handlerPlan(followingExtensions))
                                .put("pubrecReceived", true).put("pubcompReceived", true))
                                .put("totalAdmissionCalls", admissionCalls.get())
                            source.set(provenance)
                            SessionProcessTestSupport.publish(directory.resolve("exchange.json"), provenance)
                            write(publisher, 0x62, bytes { writeShort(PACKET_ID) })
                            check(commitReached.await(10, TimeUnit.SECONDS)) { "PUBREL did not reach the native release commit" }
                            publisher.soTimeout = 200
                            check(runCatching { read(publisher) }.exceptionOrNull() is SocketTimeoutException) {
                                "PUBCOMP escaped while the native release commit had not returned"
                            }
                            networkVerified.countDown()
                            CountDownLatch(1).await()
                        }
                        error("The parent must terminate the writer while its native commit gate is held")
                    }
                    val original = JsonObject(Files.readString(directory.resolve("exchange.json")))
                    val originalOwner = SessionOwnerJson.decode(original.getJsonObject("owner"))
                    val publisher = runInterruptible(Dispatchers.IO) {
                        val connected = connect(port, CLIENT_ID, clean = false, peers)
                        check(connected.second) { "The actual recovered CONNECT must restore the persistent Session" }
                        connected.first
                    }
                    val owner = withTimeout(10_000) {
                        var current = runInterruptible(Dispatchers.IO) { owned.getClient(CLIENT_ID)?.sessionOwner }
                        while (current == null || current.nodeBootId != native.nodeBootId) {
                            delay(10)
                            current = runInterruptible(Dispatchers.IO) { owned.getClient(CLIENT_ID)?.sessionOwner }
                        }
                        current
                    }
                    check(owner.sessionId == originalOwner.sessionId && owner != originalOwner)
                    val recovered = runInterruptible(Dispatchers.IO) { requireNotNull(owned.getInboundQos2Receipt(owner, PACKET_ID)) }
                    check(recovered.exchangeId.toString() == original.getString("exchangeId")) { "WAL recovery changed exchange identity" }
                    check(recovered.receivedAtMillis == original.getLong("receivedAtMillis"))
                    check(recovered.state == if (point.committed) InboundQos2State.RELEASED else InboundQos2State.WAITING)
                    val originalFollowing = original.getJsonObject("following")
                    val recoveredFollowing = runInterruptible(Dispatchers.IO) {
                        requireNotNull(owned.getInboundQos2Receipt(owner, FOLLOWING_PACKET_ID))
                    }
                    check(recoveredFollowing.exchangeId.toString() == originalFollowing.getString("exchangeId"))
                    check(recoveredFollowing.receivedAtMillis == originalFollowing.getLong("receivedAtMillis"))
                    check(recoveredFollowing.state == InboundQos2State.RELEASED &&
                        recoveredFollowing.publication == null && recoveredFollowing.extensions == null) {
                        "The later exchange committed before the original release gate must recover as RELEASED"
                    }
                    if (!point.committed) {
                        val publication = requireNotNull(recovered.publication)
                        check(publication.topicName == TOPIC && publication.payload.contentEquals(payload(nonce)))
                        check(publication.properties?.getJsonObject(0)?.getString("val") == CONTENT_TYPE)
                        val extensions = requireNotNull(recovered.extensions)
                        check(extensions.schemaVersion == 1 && extensions.metadata() == original.getJsonObject("metadata")) {
                            "WAL recovery changed admitted publication metadata"
                        }
                        check(handlerPlan(extensions) == original.getJsonArray("handlers")) {
                            "WAL recovery changed the recorded durable handler plan"
                        }
                        runInterruptible(Dispatchers.IO) {
                            owned.openMaintenance().use { maintenance ->
                                repeat(4) {
                                    check(maintenance.claimDuePublications(System.currentTimeMillis(), 64, 8, 10_000).items.isEmpty()) {
                                        "The later released work must not pass the earlier uncommitted exchange after WAL recovery"
                                    }
                                }
                            }
                        }
                    } else check(recovered.publication == null && recovered.extensions == null) {
                        "Released receipts must retain identity without the large publication"
                    }
                    val subscriber = runInterruptible(Dispatchers.IO) {
                        connect(port, "qos2-process-observer-$nonce", clean = true, peers).first.also { peer ->
                            write(peer, 0x82, bytes { writeShort(7); writeByte(0); writeUTF(TOPIC); writeByte(1) })
                            expectSubscriptionAcknowledgement(peer, 7)
                        }
                    }
                    runInterruptible(Dispatchers.IO) {
                        repeat(2) {
                            write(publisher, 0x62, bytes { writeShort(PACKET_ID) })
                            expectAcknowledgement(publisher, 0x70, PACKET_ID)
                        }
                    }
                    check(released.size == 2 && released.map { it.publicationId }.distinct().size == 1) {
                        "Repeated real PUBREL must resolve the same durable publication"
                    }
                    val publicationId = released.first().publicationId
                    check(publicationId == "qos2:${original.getString("exchangeId")}")
                    check(released.all { it.exchangeId == recovered.exchangeId && it.receivedAtMillis == recovered.receivedAtMillis })
                    runInterruptible(Dispatchers.IO) {
                        repeat(2) {
                            write(publisher, 0x62, bytes { writeShort(FOLLOWING_PACKET_ID) })
                            expectAcknowledgement(publisher, 0x70, FOLLOWING_PACKET_ID)
                        }
                    }
                    val followingPublicationId = "qos2:${originalFollowing.getString("exchangeId")}"
                    val followingReleases = released.filter { it.publicationId == followingPublicationId }
                    check(released.size == 4 && followingReleases.size == 2)
                    check(followingReleases.all { it.exchangeId == recoveredFollowing.exchangeId &&
                        it.receivedAtMillis == recoveredFollowing.receivedAtMillis })
                    val orderedPublicationIds = listOf(publicationId, followingPublicationId)
                    dispatchAllowed.set(true)
                    val receivedPayloads = runInterruptible(Dispatchers.IO) {
                        listOf(payload(nonce), followingPayload(nonce)).map { expectedPayload ->
                            val packet = read(subscriber)
                            check(packet.first == 0x32) { "The shared dispatcher must deliver a live QoS1 PUBLISH" }
                            val input = DataInputStream(packet.second.inputStream())
                            check(input.readUTF() == TOPIC)
                            val id = input.readUnsignedShort()
                            val properties = DataInputStream(ByteArray(readVariableInt(input)).also(input::readFully).inputStream())
                            check(properties.readUnsignedByte() == 3 && properties.readUTF() == CONTENT_TYPE && properties.available() == 0)
                            val value = input.readAllBytes()
                            check(value.contentEquals(expectedPayload)) { "WAL recovery changed the original binary payload or publisher FIFO order" }
                            write(subscriber, 0x40, bytes { writeShort(id) })
                            value
                        }
                    }
                    withTimeout(10_000) { while (completed.size < 2) delay(10) }
                    check(claimed.map { it.publicationId } == orderedPublicationIds && completed.toList() == claimed.toList()) {
                        "Each exchange must produce one accepted dispatch and exact completion in original receive order"
                    }
                    check(completed.all { it.sourceOwner == originalOwner }) { "Recovery replaced publication provenance with the new owner" }
                    check(completed.map { it.expiryStartedAtMillis } ==
                        listOf(recovered.receivedAtMillis, recoveredFollowing.receivedAtMillis)) { "Queuing and recovery reset message expiry" }
                    check(admissionCalls.get() == 0) { "PUBREL recovery must not rerun publish admission" }
                    check(handlerCalls.size == 2 && handlerCalls.map { it.getString("publicationId") } == orderedPublicationIds) {
                        "Each recovered exchange must invoke its recorded durable handler once in FIFO order"
                    }
                    handlerCalls.zip(listOf(original, originalFollowing)).forEach { (handled, admitted) ->
                        check(handled.getString("handlerId") == HANDLER_ID && handled.getInteger("handlerVersion") == HANDLER_VERSION)
                        check(handled.getString("sourceClientId") == CLIENT_ID)
                        check(handled.getJsonObject("metadata") == admitted.getJsonObject("metadata")) {
                            "The recovered durable handler did not receive the original nested metadata"
                        }
                        check(handled.getJsonArray("handlers") == admitted.getJsonArray("handlers")) {
                            "The recovered durable handler did not receive its original versioned plan"
                        }
                    }
                    val handled = handlerCalls.first()
                    val finalReceipt = runInterruptible(Dispatchers.IO) { requireNotNull(owned.getInboundQos2Receipt(owner, PACKET_ID)) }
                    check(finalReceipt.exchangeId == recovered.exchangeId && finalReceipt.state == InboundQos2State.RELEASED)
                    val finalFollowing = runInterruptible(Dispatchers.IO) {
                        requireNotNull(owned.getInboundQos2Receipt(owner, FOLLOWING_PACKET_ID))
                    }
                    check(finalFollowing.exchangeId == recoveredFollowing.exchangeId && finalFollowing.state == InboundQos2State.RELEASED)
                    runInterruptible(Dispatchers.IO) {
                        subscriber.soTimeout = 200
                        check(runCatching { read(subscriber) }.exceptionOrNull() is SocketTimeoutException) {
                            "A duplicate PUBREL caused another subscriber publication"
                        }
                    }
                    JsonObject().put("sessionPresent", true).put("sessionId", owner.sessionId)
                        .put("exchangeId", recovered.exchangeId.toString()).put("publicationId", publicationId)
                        .put("initialState", recovered.state.name).put("state", finalReceipt.state.name)
                        .put("receivedPayload", Base64.getEncoder().encodeToString(receivedPayloads.first())).put("contentType", CONTENT_TYPE)
                        .put("claimed", claimed.size).put("completed", completed.size).put("duplicatePubrelIdempotent", true)
                        .put("admissionCalls", admissionCalls.get()).put("handlerCalls", handlerCalls.size).put("handled", handled)
                        .put("publicationOrder", JsonArray(orderedPublicationIds))
                        .put("claimedOrder", JsonArray(claimed.map { it.publicationId }))
                        .put("completedOrder", JsonArray(completed.map { it.publicationId }))
                        .put("receivedPayloads", JsonArray(receivedPayloads.map { Base64.getEncoder().encodeToString(it) }))
                        .put("following", JsonObject().put("exchangeId", recoveredFollowing.exchangeId.toString())
                            .put("publicationId", followingPublicationId).put("receivedAtMillis", recoveredFollowing.receivedAtMillis)
                            .put("initialState", recoveredFollowing.state.name).put("state", finalFollowing.state.name)
                            .put("handled", handlerCalls.last()))
                }
            }.put("pid", ProcessHandle.current().pid()).put("nonce", nonce).put("point", point.name)
                .put("walMode", configuration.dataStorageConfiguration.walMode.name)
        }
        // Completion is recorded only after the recovered Ignite node physically closes.
        SessionProcessTestSupport.publish(directory.resolve("recovered.json"), result)
    }

    private fun handlerRegistry(mode: String, nonce: String, admissionCalls: AtomicInteger,
        handlerCalls: MutableList<JsonObject>): HandlerRegistry = HandlerRegistry().apply {
        registerPublishAdmission(object : StepHandler<MqttPublishMessage>() {
            override suspend fun handle(context: ChainContext<MqttPublishMessage>, next: suspend () -> Unit) {
                admissionCalls.incrementAndGet()
                check(mode == "write") { "Recovery must use recorded metadata instead of rerunning admission" }
                context.setPublicationMetadata(when (context.message.messageId()) {
                    PACKET_ID -> publicationMetadata(nonce)
                    FOLLOWING_PACKET_ID -> followingMetadata(nonce)
                    else -> error("Unexpected publication in the WAL fixture")
                })
                next()
            }
        }, HandlerPosition.FIRST)
        fun registerResolver(handlerVersion: Int) {
            registerDurablePublishHandler(object : DurablePublishHandler {
                override val id = HANDLER_ID
                override val version = handlerVersion
                override suspend fun handle(context: DurablePublishContext) {
                    check(mode == "recover") { "Publication escaped the held dispatch gate before JVM death" }
                    check(version == HANDLER_VERSION) { "Recovered publication selected the current handler instead of its recorded version" }
                    check(context.publication.topicName == TOPIC && (context.publication.payload.contentEquals(payload(nonce)) ||
                        context.publication.payload.contentEquals(followingPayload(nonce))))
                    handlerCalls += JsonObject().put("handlerId", id).put("handlerVersion", version)
                        .put("publicationId", context.publicationId).put("sourceClientId", context.sourceClientId)
                        .put("metadata", context.publicationMetadata()).put("handlers", handlerPlan(context.extensions))
                        .put("resolverPid", ProcessHandle.current().pid())
                }
            })
        }
        // A fresh recovery JVM must register the old resolver, even after a newer version becomes active.
        registerResolver(HANDLER_VERSION)
        if (mode == "recover") registerResolver(HANDLER_VERSION + 1)
    }

    private fun handlerPlan(extensions: PublicationExtensions): JsonArray = JsonArray(extensions.handlers.map {
        JsonObject().put("id", it.id).put("version", it.version)
    })

    private suspend fun <T> withBroker(storage: StorageManager, native: StorageManager, registry: HandlerRegistry,
        block: suspend (Int, MutableList<Socket>) -> T): T {
        val port = ServerSocket(0).use { it.localPort }
        val config = TaiyiConfig.fromJson(JsonObject().put("mqtt", JsonObject().put("allowAnonymous", true)
            .put("checkAuthorization", false).put("connectionTimeout", 10_000)
            .put("tcp", JsonObject().put("host", "127.0.0.1").put("port", port))
            .put("websocket", JsonObject().put("host", "127.0.0.1").put("port", ServerSocket(0).use { it.localPort }))))
        Application.config = config
        Application.storageManager = storage
        Application.nodeId = NODE_ID
        Application.clientManager = ClientManager(config.mqtt)
        Application.subTreeManager = SubscriptionTreeManager(storage)
        Application.handlerRegistry = registry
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
                deployments += vertx.deployVerticle(SessionMaintainVerticle(Application.clientManager, storage, NODE_ID)).coAwait()
                deployments += vertx.deployVerticle(ConnectionVerticle()).coAwait()
            }
            return block(port, peers)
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
                deployments.asReversed().forEach { deployment -> finish { vertx.undeploy(deployment).coAwait() } }
                finish { vertx.close().coAwait() }
                finish { runInterruptible(Dispatchers.IO) { native.stopAsyncListeners() } }
                if (failures.isNotEmpty()) {
                    val failure = primary
                    if (failure != null) failures.forEach { failure.addSuppressed(it) }
                    else throw IllegalStateException("Recovered QoS2 broker cleanup failed", failures.first()).also {
                        failures.drop(1).forEach(it::addSuppressed)
                    }
                }
            }
        }
    }

    private fun connect(port: Int, clientId: String, clean: Boolean,
        peers: MutableList<Socket>): Pair<Socket, Boolean> {
        val peer = Socket("127.0.0.1", port).apply { soTimeout = 20_000 }.also(peers::add)
        write(peer, 0x10, bytes {
            writeUTF("MQTT"); writeByte(5); writeByte(if (clean) 2 else 0); writeShort(30)
            writeByte(5); writeByte(0x11); writeInt(if (clean) 0 else 600); writeUTF(clientId)
        })
        val connack = read(peer)
        check(connack.first == 0x20 && connack.second.size >= 3 && connack.second[1].toInt() == 0) {
            "Actual TCP CONNECT did not receive a successful MQTT5 CONNACK"
        }
        return peer to (connack.second[0].toInt() and 1 == 1)
    }

    private fun expectAcknowledgement(peer: Socket, header: Int, packetId: Int) {
        val packet = read(peer)
        check(packet.first == header) { "Expected MQTT header $header but received ${packet.first}" }
        val body = DataInputStream(packet.second.inputStream())
        check(body.readUnsignedShort() == packetId)
        check(body.available() == 0 || body.readUnsignedByte() == 0) { "The MQTT acknowledgement rejected the packet" }
    }

    private fun expectSubscriptionAcknowledgement(peer: Socket, packetId: Int) {
        val packet = read(peer)
        check(packet.first == 0x90) { "Expected a SUBACK packet" }
        val body = DataInputStream(packet.second.inputStream())
        check(body.readUnsignedShort() == packetId) { "SUBACK acknowledged another packet" }
        val properties = DataInputStream(ByteArray(readVariableInt(body)).also(body::readFully).inputStream())
        var reasonStringPresent = false
        while (properties.available() > 0) {
            when (val propertyId = readVariableInt(properties)) {
                0x1F -> {
                    check(!reasonStringPresent) { "SUBACK repeated its Reason String property" }
                    reasonStringPresent = true
                    properties.readUTF()
                }
                0x26 -> {
                    properties.readUTF()
                    properties.readUTF()
                }
                else -> error("Invalid SUBACK property $propertyId")
            }
        }
        check(body.available() == 1 && body.readUnsignedByte() == 1) {
            "The single requested subscription must be granted QoS 1"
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
        return header to ByteArray(readVariableInt(input)).also(input::readFully)
    }

    private fun readVariableInt(input: DataInputStream): Int {
        var value = 0
        var multiplier = 1
        do {
            check(multiplier <= 128 * 128 * 128)
            val digit = input.readUnsignedByte()
            value += (digit and 127) * multiplier
            multiplier *= 128
        } while (digit and 128 != 0)
        return value
    }
}
