package com.wind.taiyi.e2e.session

import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.MqttServerConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.RetainedMaintenance
import com.wind.taiyi.storage.RetainedMaintenanceResult
import com.wind.taiyi.storage.RetainedMessage
import com.wind.taiyi.storage.RetainedMessageStorage
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.ignite.IgniteRetainedMessageStorage
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.verticles.maintain.SessionMaintainVerticle
import com.wind.taiyi.support.collectRetainedPages
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Context
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.runBlocking
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCache
import org.apache.ignite.Ignition
import org.apache.ignite.cache.CachePeekMode
import org.apache.ignite.cache.query.Query
import org.apache.ignite.cache.query.QueryCursor
import org.apache.ignite.cache.query.ScanQuery
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.events.CacheQueryExecutedEvent
import org.apache.ignite.events.DiscoveryEvent
import org.apache.ignite.events.Event
import org.apache.ignite.events.EventType
import org.apache.ignite.lang.IgniteClosure
import org.apache.ignite.lang.IgnitePredicate
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import java.net.InetSocketAddress
import java.net.Socket
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID
import java.util.concurrent.CompletableFuture
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicLong

/** Two real servers; only the survivor runs the production retained maintenance job. */
object RetainedCleanupTopologyTestNode {
    private const val SENTINEL = "topology/process/sentinel"
    private const val FUTURE = "topology/process/future"
    private const val REPLACED = "topology/process/replaced"
    private const val NEW_EXPIRED = "topology/process/expired-new"

    @JvmStatic
    fun main(args: Array<String>) {
        require(args.size == 7 || args.size == 9)
        val role = args[0]
        require(args[1] == "QUERY_NODE_DEPARTURE")
        require((role == "peer" && args.size == 7) || (role == "survivor" && args.size == 9))
        val directory = Path.of(args[2])
        val nonce = args[3]
        val discoveryPort = args[4].toInt()
        val configuration = SessionProcessTestSupport.configuration(directory.resolve("ignite-work"),
            discoveryPort, args[5].toInt(), "retained-topology-$role-$nonce").apply {
            setIncludeEventTypes(EventType.EVT_CACHE_QUERY_EXECUTED, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED)
            if (role == "survivor") {
                (discoverySpi as TcpDiscoverySpi).ipFinder = TcpDiscoveryVmIpFinder(true)
                    .setAddresses(listOf("127.0.0.1:$discoveryPort", "127.0.0.1:${args[7]}"))
            }
        }
        Socket().use { socket ->
            socket.connect(InetSocketAddress("127.0.0.1", args[6].toInt()), 5_000)
            socket.soTimeout = 90_000
            Ignition.start(configuration).use { ignite ->
                val channel = Control(socket, role, nonce, ignite.cluster().localNode().id())
                try {
                    if (role == "peer") peer(ignite, channel, discoveryPort)
                    else survivor(ignite, channel, nonce, UUID.fromString(args[8]))
                } catch (failure: Throwable) {
                    runCatching { channel.emit("FAILED", JsonObject().put("reason", failure.toString())) }
                        .onFailure { if (it !== failure) failure.addSuppressed(it) }
                    throw failure
                }
            }
        }
    }

    private fun peer(ignite: Ignite, channel: Control, discoveryPort: Int) {
        // Activation waits for the survivor, so both real servers enter the persistent baseline.
        check(ignite.cluster().state() == ClusterState.INACTIVE)
        val firstQuery = CompletableFuture<JsonObject>()
        val count = AtomicInteger()
        val listener = IgnitePredicate<Event> { event ->
            if (event is CacheQueryExecutedEvent<*, *> && event.cacheName() == CacheName.RETAINED_MESSAGES && event.queryType() == "SCAN") {
                count.incrementAndGet()
                firstQuery.complete(JsonObject().put("eventNodeId", event.node().id().toString())
                    .put("queryType", event.queryType()).put("cacheName", event.cacheName())
                    .put("subjectId", event.subjectId()?.toString()))
            }
            true
        }
        ignite.events().localListen(listener, EventType.EVT_CACHE_QUERY_EXECUTED)
        try {
            channel.emit("READY", JsonObject().put("discoveryPort", discoveryPort))
            channel.await("OBSERVE_QUERY")
            channel.emit("REMOTE_SCAN", firstQuery.get(30, TimeUnit.SECONDS).put("eventCount", count.get()))
            // The parent kills this exact JVM only after observing the real query event.
            channel.await("STOP")
        } finally {
            ignite.events().stopLocalListen(listener, EventType.EVT_CACHE_QUERY_EXECUTED)
        }
    }

    private fun survivor(ignite: Ignite, channel: Control, nonce: String, peerId: UUID) {
        val cluster = ignite.cluster()
        val survivorId = cluster.localNode().id()
        check(cluster.forServers().nodes().map { it.id() }.toSet() == setOf(peerId, survivorId))
        cluster.state(ClusterState.ACTIVE)
        check(requireNotNull(cluster.currentBaselineTopology()).map { it.consistentId().toString() }.toSet() ==
            setOf("retained-topology-peer-$nonce", "retained-topology-survivor-$nonce"))
        val departed = CompletableFuture<DiscoveryEvent>()
        val listener = IgnitePredicate<Event> { event ->
            if (event is DiscoveryEvent && event.eventNode().id() == peerId) departed.complete(event)
            true
        }
        ignite.events().localListen(listener, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED)
        val release = CountDownLatch(1)
        val probe = CursorProbe(ignite)
        val baseTime = System.currentTimeMillis()
        val clock = MutableClock(baseTime)
        val configurations = CacheConfigurations.fromJson(JsonObject())
        val manager = IgniteStorageManager(ignite, configurations)
        val retained = IgniteRetainedMessageStorage(probe.observedIgnite(), configurations.retainedMessages, clock)
        val held = CompletableFuture<RetainedMaintenanceResult>()
        val cleaned = CompletableFuture<JsonArray>()
        val steps = JsonArray()
        val firstStep = AtomicBoolean(true)
        val openedHandles = AtomicInteger()
        val closedHandles = AtomicInteger()
        val observedRetained = object : RetainedMessageStorage by retained {
            override fun openMaintenance(): RetainedMaintenance {
                check(Context.isOnWorkerThread())
                val maintenance = retained.openMaintenance()
                openedHandles.incrementAndGet()
                return object : RetainedMaintenance {
                    override fun step(maxScanned: Int): RetainedMaintenanceResult {
                        check(Context.isOnWorkerThread())
                        val first = firstStep.getAndSet(false)
                        try {
                            return maintenance.step(maxScanned).also { result ->
                                if (first) {
                                    held.complete(result)
                                    check(release.await(90, TimeUnit.SECONDS)) { "Parent did not release the held native batch" }
                                } else if (!cleaned.isDone) {
                                    steps.add(stepJson(result))
                                    if (!result.scanIncomplete && steps.sumOf { (it as JsonObject).getInteger("removed") } == 2) {
                                        cleaned.complete(steps.copy())
                                    }
                                }
                            }
                        } catch (failure: Throwable) {
                            if (first) held.completeExceptionally(failure)
                            throw failure
                        }
                    }

                    override fun close() {
                        check(Context.isOnWorkerThread())
                        maintenance.close()
                        closedHandles.incrementAndGet()
                    }
                }
            }
        }
        val storage = object : StorageManager by manager {
            override val retainedMessageStorage: RetainedMessageStorage = observedRetained
        }
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(3))
        var deployment: String? = null
        var primary: Throwable? = null
        var report: JsonObject? = null
        try {
            val affinity = ignite.affinity<String>(CacheName.RETAINED_MESSAGES)
            val expiredOriginal = (0 until 10_000).map { "topology/process/expired-original-$it" }
                .first { requireNotNull(affinity.mapKeyToNode(it)).id() == peerId }
            repeat(65) { save(retained, "topology/filler/$it", "FILLER-$nonce-$it") }
            save(retained, SENTINEL, "SENTINEL-$nonce")
            save(retained, FUTURE, "FUTURE-$nonce", 3_600)
            save(retained, REPLACED, "OLD-$nonce", 1)
            save(retained, expiredOriginal, "EXPIRED-$nonce", 1)
            check(retained.cache.rebalance().get(30_000))
            val backupPresent = retained.cache.localPeek(expiredOriginal, CachePeekMode.BACKUP) != null
            check(backupPresent) { "The survivor must own the peer-primary record's physical backup before the kill" }
            deployment = runBlocking {
                vertx.deployVerticle(SessionMaintainVerticle(ClientManager(MqttServerConfig.fromJson(JsonObject())), storage,
                    "retained-topology-survivor-$nonce")).coAwait()
            }
            val first = held.get(30, TimeUnit.SECONDS)
            check(first.scanned == 64 && first.removed == 0 && first.failedRecords == 0 && first.scanIncomplete)
            channel.emit("CURSOR_HELD", JsonObject().put("topologyVersion", cluster.topologyVersion())
                .put("members", memberIds(ignite)).put("baseTimeMillis", baseTime)
                .put("baselineIds", JsonArray(requireNotNull(cluster.currentBaselineTopology()).map { it.consistentId().toString() }))
                .put("cacheMode", configurations.retainedMessages.cacheMode).put("backups", configurations.retainedMessages.backups)
                .put("expiredOriginalTopic", expiredOriginal).put("expiredPrimaryNodeId", peerId.toString())
                .put("backupPresent", backupPresent).put("firstStep", stepJson(first)).put("cursors", probe.snapshot()))
            channel.await("MUTATE")
            save(retained, REPLACED, "REPLACEMENT-$nonce")
            save(retained, NEW_EXPIRED, "NEW-EXPIRED-$nonce", 0)
            channel.emit("MUTATED", JsonObject().put("replacementSaved", true).put("unreadExpiredSaved", true)
                .put("cursors", probe.snapshot()))
            channel.await("AWAIT_DEPARTURE")
            val departure = departed.get(30, TimeUnit.SECONDS)
            check(cluster.forServers().nodes().map { it.id() } == listOf(survivorId))
            check(retained.cache.rebalance().get(30_000))
            clock.nowMillis.set(baseTime + 2_000L)
            channel.emit("TOPOLOGY_LEFT", JsonObject().put("departedNodeId", departure.eventNode().id().toString())
                .put("eventType", departure.type()).put("topologyVersion", departure.topologyVersion())
                .put("members", memberIds(ignite)))
            channel.await("RESUME")
            release.countDown()
            val completedSteps = cleaned.get(30, TimeUnit.SECONDS)
            // Public removal does not perform lazy expiry. Both checks precede every replay read.
            val absent = JsonObject()
            for (topic in listOf(expiredOriginal, NEW_EXPIRED)) {
                val removed = retained.removeRetainedMessage(topic)
                check(!removed) { "Production sweep left unread expired data: $topic" }
                absent.put(topic, removed)
            }
            repeat(65) { index ->
                check(retained.getRetainedMessage("topology/filler/$index")?.message?.payload()?.toString() == "FILLER-$nonce-$index")
            }
            val exact = JsonObject(listOf(SENTINEL, FUTURE, REPLACED).associateWith { topic ->
                messageJson(requireNotNull(retained.getRetainedMessage(topic)))
            })
            val wildcard = JsonObject(retained.collectRetainedPages("topology/process/#").mapValues { messageJson(it.value) })
            check(exact == wildcard)
            report = JsonObject().put("steps", completedSteps).put("expiredRemovalResults", absent)
                .put("observation", JsonObject().put("exact", exact).put("wildcard", wildcard))
                .put("preservedFillers", 65)
        } catch (failure: Throwable) {
            primary = failure
            throw failure
        } finally {
            release.countDown()
            val failures = mutableListOf<Throwable>()
            listOf<() -> Unit>(
                { deployment?.let { id -> runBlocking { vertx.undeploy(id).coAwait() } } },
                { runBlocking { vertx.close().coAwait() } },
                { ignite.events().stopLocalListen(listener, EventType.EVT_NODE_LEFT, EventType.EVT_NODE_FAILED) },
                { manager.stopAsyncListeners() }
            ).forEach { close -> runCatching(close).onFailure(failures::add) }
            if (failures.isNotEmpty()) {
                val failure = IllegalStateException("Topology survivor cleanup failed", failures.first())
                failures.drop(1).forEach(failure::addSuppressed)
                primary?.addSuppressed(failure) ?: throw failure
            }
        }
        check(openedHandles.get() == 1 && closedHandles.get() == 1)
        // Close native resources before reporting success; outer use is an idempotent safety net.
        ignite.close()
        channel.emit("COMPLETE", requireNotNull(report).put("cursors", probe.snapshot()).put("closed", true))
    }

    private fun memberIds(ignite: Ignite) = JsonArray(ignite.cluster().forServers().nodes().map { it.id().toString() }.sorted())

    private fun save(storage: RetainedMessageStorage, topic: String, payload: String, expiry: Int? = null) {
        storage.saveRetainedMessage(topic, MqttPublishMessage.create(0, MqttQoS.AT_LEAST_ONCE, false, true,
            topic, Buffer.buffer(payload), MqttProperties().apply { expiry?.let { add(MqttProperties.IntegerProperty(0x02, it)) } }))
    }

    private fun stepJson(result: RetainedMaintenanceResult) = JsonObject().put("scanned", result.scanned)
        .put("removed", result.removed).put("failedRecords", result.failedRecords).put("scanIncomplete", result.scanIncomplete)

    private fun messageJson(retained: RetainedMessage) = JsonObject().put("topic", retained.message.topicName())
        .put("payload", retained.message.payload().toString(Charsets.UTF_8)).put("qos", retained.message.qosLevel().value())
        .put("retain", retained.message.isRetain).put("expiresAtMillis", retained.expiresAtMillis)
        .put("expiryIntervalSeconds", (retained.message.properties().getProperty(0x02) as? MqttProperties.IntegerProperty)
            ?.let { Integer.toUnsignedLong(it.value()) })

    private class MutableClock(initial: Long) : Clock() {
        val nowMillis = AtomicLong(initial)
        override fun getZone(): ZoneId = ZoneOffset.UTC
        override fun withZone(zone: ZoneId): Clock { require(zone == ZoneOffset.UTC); return this }
        override fun instant(): Instant = Instant.ofEpochMilli(millis())
        override fun millis(): Long = nowMillis.get()
    }

    /** Transparently delegates native scan/open/close; it never supplies rows or a fake topology. */
    private class CursorProbe(private val real: Ignite) {
        private val events = JsonArray()
        private val live = mutableSetOf<Int>()
        private var opened = 0
        private var closed = 0

        fun observedIgnite(): Ignite = object : Ignite by real {
            override fun <K, V> getOrCreateCache(configuration: CacheConfiguration<K, V>): IgniteCache<K, V> {
                val native = real.getOrCreateCache(configuration)
                if (configuration.name != CacheName.RETAINED_MESSAGES) return native
                return object : IgniteCache<K, V> by native {
                    override fun <T, R> query(query: Query<T>, transformer: IgniteClosure<T, R>): QueryCursor<R> {
                        val cursor = native.query(query, transformer)
                        if (query !is ScanQuery<*, *>) return cursor
                        val id = synchronized(this@CursorProbe) {
                            val id = ++opened
                            check(live.add(id))
                            record("open", id)
                            id
                        }
                        return object : QueryCursor<R> by cursor {
                            override fun close() {
                                cursor.close()
                                synchronized(this@CursorProbe) {
                                    if (live.remove(id)) { closed++; record("close", id) }
                                }
                            }
                        }
                    }
                }
            }
        }

        private fun record(event: String, id: Int) {
            events.add(JsonObject().put("event", event).put("cursorId", id).put("topologyVersion", real.cluster().topologyVersion()))
        }

        @Synchronized
        fun snapshot(): JsonObject = JsonObject().put("opened", opened).put("closed", closed).put("active", live.size)
            .put("events", events.copy())
    }

    private class Control(socket: Socket, private val role: String, private val nonce: String, private val nodeId: UUID) {
        private val reader = socket.getInputStream().bufferedReader(Charsets.UTF_8)
        private val writer = socket.getOutputStream().bufferedWriter(Charsets.UTF_8)

        fun await(expected: String) {
            val line = StringBuilder()
            while (true) {
                val next = reader.read()
                check(next != -1) { "Parent closed before $expected" }
                if (next == '\n'.code) break
                check(line.length < 4_096) { "Parent command is too large" }
                line.append(next.toChar())
            }
            val command = JsonObject(line.toString())
            check(command.getString("nonce") == nonce && command.getString("command") == expected) { "Unexpected parent command: $command" }
        }

        fun emit(event: String, body: JsonObject = JsonObject()) {
            writer.write(body.copy().put("event", event).put("role", role).put("nonce", nonce)
                .put("pid", ProcessHandle.current().pid()).put("nodeId", nodeId.toString()).encode())
            writer.newLine()
            writer.flush()
        }
    }
}
