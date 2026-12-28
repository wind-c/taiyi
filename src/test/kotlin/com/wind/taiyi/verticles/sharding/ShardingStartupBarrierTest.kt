package com.wind.taiyi.verticles.sharding

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.chain.MessageType
import com.wind.taiyi.chain.StepHandler
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.codec.parseResponse
import com.wind.taiyi.codec.replySuccess
import com.wind.taiyi.common.BrokerLifecycle
import com.wind.taiyi.common.EventBusAddress
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.SessionIdentity
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.storage.SubscriptionAggInfo
import com.wind.taiyi.storage.SubscriptionStorage
import com.wind.taiyi.verticles.MainVerticle
import com.wind.taiyi.verticles.sharding.utils.ConsistentHasher
import com.wind.taiyi.verticles.sharding.utils.ShardingKeyGenerator
import io.mockk.coEvery
import io.mockk.every
import io.mockk.mockk
import io.mockk.mockkObject
import io.mockk.unmockkObject
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Future
import io.vertx.core.Verticle
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.Message
import io.vertx.core.eventbus.MessageConsumer
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.CoroutineVerticle
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.mqtt.messages.MqttSubscribeMessage
import io.vertx.mqtt.messages.MqttUnsubscribeMessage
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.CoroutineStart
import kotlinx.coroutines.Deferred
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.Job
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.async
import kotlinx.coroutines.cancel
import kotlinx.coroutines.launch
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import kotlinx.coroutines.withTimeoutOrNull
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.security.MessageDigest
import java.util.HexFormat
import java.util.UUID
import java.util.concurrent.CopyOnWriteArrayList
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicBoolean
import java.util.concurrent.atomic.AtomicInteger
import java.util.concurrent.atomic.AtomicReference

class ShardingStartupBarrierTest {
    @Test
    // 跨节点发出的分片路由必须与接收方已加载的拓扑一致。
    fun `remote shard route requires the receiver topology fingerprint`() = runBlocking {
        val localBoot = UUID.fromString("00000000-0000-0000-0000-000000000001")
        val peerBoot = UUID.fromString("00000000-0000-0000-0000-000000000002")
        val previousPeerBoot = UUID.fromString("00000000-0000-0000-0000-000000000003")
        val boots = mapOf(LOCAL_NODE to localBoot, PEER_NODE to peerBoot)
        val ring = ConsistentHasher(150).apply { addNodes(boots.keys) }
        val topic = (0..1023).asSequence().map { "remote-route-$it" }.first { ring.getNode(it) == LOCAL_NODE }
        val restored = restoredSubscriptions().single()
        val owners = restored.clientOwners.mapValues { (_, owner) -> owner.copy(nodeBootId = peerBoot) }
        val subscriptions = listOf(restored.copy(topicFilter = topic, clientOwners = owners.toMutableMap()))
        val fingerprintHeader = "taiyi-shard-routing-fingerprint"

        fun fingerprint(sourcePeerBoot: UUID, routingVersion: Int = 3): String {
            val members = listOf(listOf(LOCAL_NODE, localBoot.toString()), listOf(PEER_NODE, sourcePeerBoot.toString()))
            val snapshot = JsonArray(listOf(routingVersion, 150, 2, members)).encode()
            return HexFormat.of().formatHex(MessageDigest.getInstance("SHA-256").digest(snapshot.toByteArray(Charsets.UTF_8)))
        }

        withSharding(queryKeys = { setOf(topic) }, queryShard = { subscriptions }, initialMembers = boots.keys,
            nodeBoots = { boots }) {
            deploy()
            val publication = MqttPublishMessageImpl(45, MqttQoS.AT_LEAST_ONCE, false, false,
                topic, Buffer.buffer("peer-publication"), MqttProperties.NO_PROPERTIES)
            val envelope = TransmissiblePublishMessage(clientId = "publisher", nodeId = PEER_NODE,
                actualTopic = topic, timestamp = System.currentTimeMillis(), message = publication, sequence = 45L)
            val currentFingerprint = fingerprint(peerBoot)

            suspend fun route(vararg fingerprints: String): Message<JsonObject> {
                val options = DeliveryOptions().setSendTimeout(2_000)
                fingerprints.forEach { options.addHeader(fingerprintHeader, it) }
                return vertx.eventBus().request<JsonObject>(EventBusAddress.routeMessageAddr(LOCAL_NODE), envelope,
                    options).coAwait()
            }

            val stale = route(fingerprint(previousPeerBoot)).parseResponse()
            assertFalse(stale.success, "A peer with the previous process UUID must not receive a successful acknowledgement")
            assertTrue(stale.isRetryable())
            assertEquals(0, receivedCount.get())

            val previousFormat = route(fingerprint(peerBoot, routingVersion = 2)).parseResponse()
            assertFalse(previousFormat.success, "The previous shard candidate format omits the root shard")
            assertTrue(previousFormat.isRetryable())
            assertEquals(0, receivedCount.get())

            val missing = route().parseResponse()
            assertFalse(missing.success, "A missing topology fingerprint must not authorize delivery")
            assertTrue(missing.isRetryable())
            assertEquals(0, receivedCount.get())

            val duplicate = route(currentFingerprint, currentFingerprint).parseResponse()
            assertFalse(duplicate.success, "An ambiguous topology fingerprint must not authorize delivery")
            assertTrue(duplicate.isRetryable())
            assertEquals(0, receivedCount.get())

            val current = route(currentFingerprint)
            assertTrue(current.parseResponse().success)
            assertEquals(listOf(currentFingerprint), current.headers().getAll(fingerprintHeader))
            assertEquals(owners, withTimeout(5_000) { received.await() }.subscriberOwners)
            assertEquals(1, receivedCount.get())
        }
    }

    @ParameterizedTest(name = "blocked recovery query={0}")
    @ValueSource(strings = ["online", "persistent"])
    // 分片转移后，新所有者在完成订阅恢复前拒绝确认发布。
    fun `QoS1 rejects a migrating shard until its subscriptions are restored`(phase: String) = runBlocking {
        val departed = ClusterNodeIdentity("sharding-startup-departed", UUID.randomUUID())
        val remaining = setOf(LOCAL_NODE, PEER_NODE)
        val initial = remaining + departed.nodeId
        val previousRing = ConsistentHasher(150).apply { addNodes(initial) }
        val nextRing = ConsistentHasher(150).apply { addNodes(remaining) }
        // A literal system topic isolates the moving shard from the root wildcard shard.
        val topic = (0..1023).asSequence().map { "\$moving-shard-$it" }.first {
            previousRing.getNode(it) == departed.nodeId && nextRing.getNode(it) == LOCAL_NODE
        }
        val subscriptions = restoredSubscriptions().map { it.copy(topicFilter = topic) }
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val queries = AtomicInteger()
        fun blockRuntimeQuery(query: String) {
            if (phase == query && queries.incrementAndGet() > 1) {
                entered.complete(Unit)
                check(release.await(5, TimeUnit.SECONDS)) { "Migrating shard query was not released" }
            }
        }
        withSharding(queryKeys = {
            blockRuntimeQuery("online")
            setOf(topic)
        }, queryShard = { shardKey ->
            assertEquals(topic, shardKey)
            subscriptions
        }, queryPersistentFilters = {
            blockRuntimeQuery("persistent")
            emptyMap()
        }, initialMembers = initial, release = { release.countDown() }) {
            deploy()
            val rebalance = leave(departed, remaining)
            withTimeout(5_000) { entered.await() }

            val publish = MqttPublishMessageImpl(42, MqttQoS.AT_LEAST_ONCE, false, false,
                topic, Buffer.buffer("migrating-publication"), MqttProperties.NO_PROPERTIES)
            val envelope = TransmissiblePublishMessage(clientId = "publisher", nodeId = LOCAL_NODE,
                actualTopic = topic, timestamp = System.currentTimeMillis(), message = publish, sequence = 42L)
            val rejected = publishWithConfirmation(envelope)
            assertFalse(rejected.success, "The new owner must not confirm publication before restoring subscriptions")
            assertTrue(rejected.isRetryable())
            assertEquals(0, receivedCount.get())

            release.countDown()
            withTimeout(5_000) { rebalance.join() }

            val accepted = publishWithConfirmation(envelope)
            assertTrue(accepted.success)
            val forwarded = withTimeout(5_000) { received.await() }
            assertEquals(1, receivedCount.get())
            assertEquals(PEER_NODE, forwarded.targetNodeId)
            assertEquals(subscriptions.single().clientOwners, forwarded.subscriberOwners)
            assertEquals(topic, forwarded.actualTopic)
        }
    }

    @Test
    // 节点 ID 不变、进程更换时，恢复只保留当前进程的订阅。
    fun `a restarted peer only receives publications after rebuilding its subscriptions`() = runBlocking {
        val departed = ClusterNodeIdentity(PEER_NODE, UUID.randomUUID())
        val replacement = UUID.randomUUID()
        val members = setOf(LOCAL_NODE, PEER_NODE)
        val hasher = ConsistentHasher(150).apply { addNodes(members) }
        val topic = (0..1023).asSequence().map { "\$restarted-peer-$it" }.first { hasher.getNode(it) == LOCAL_NODE }
        val localBoot = UUID.randomUUID()
        val currentBoots = AtomicReference(mapOf(LOCAL_NODE to localBoot, PEER_NODE to departed.bootId))
        val sourceGroup = restoredSubscriptions().single()
        val oldOwners = sourceGroup.clientOwners.mapValues { (_, owner) -> owner.copy(nodeBootId = departed.bootId) }
        val newOwner = oldOwners.values.first().copy(clientId = "reconnected-client", nodeBootId = replacement)
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val keyQueries = AtomicInteger()
        withSharding(queryKeys = {
            if (keyQueries.incrementAndGet() > 1) {
                entered.complete(Unit)
                check(release.await(5, TimeUnit.SECONDS)) { "Replacement peer query was not released" }
            }
            setOf(topic)
        }, queryShard = {
            // Storage may still expose prior boot rows before the session maintenance fence.
            val owners = if (currentBoots.get()[PEER_NODE] == replacement) oldOwners + (newOwner.clientId to newOwner)
                else oldOwners
            listOf(sourceGroup.copy(topicFilter = topic, clientIds = owners.keys.toMutableSet(),
                clientOwners = owners.toMutableMap()))
        }, initialMembers = members, nodeBoots = currentBoots::get, release = { release.countDown() }) {
            deploy()
            currentBoots.set(mapOf(LOCAL_NODE to localBoot, PEER_NODE to replacement))
            val rebalance = leave(departed, members)
            withTimeout(5_000) { entered.await() }
            val publish = MqttPublishMessageImpl(43, MqttQoS.AT_LEAST_ONCE, false, false,
                topic, Buffer.buffer("replacement-publication"), MqttProperties.NO_PROPERTIES)
            val envelope = TransmissiblePublishMessage(clientId = "publisher", nodeId = LOCAL_NODE,
                actualTopic = topic, timestamp = System.currentTimeMillis(), message = publish, sequence = 43L)

            val rejected = publishWithConfirmation(envelope)
            assertFalse(rejected.success)
            assertTrue(rejected.isRetryable())
            assertEquals(0, receivedCount.get())
            release.countDown()
            withTimeout(5_000) { rebalance.join() }

            assertTrue(publishWithConfirmation(envelope).success)
            val forwarded = withTimeout(5_000) { received.await() }
            assertEquals(mapOf(newOwner.clientId to newOwner), forwarded.subscriberOwners)
            assertEquals(1, receivedCount.get())
        }
    }

    @Test
    // 重叠的拓扑事件以最后一次成员变更后的分片归属为准。
    fun `overlapping membership changes restore routing for the latest membership`() = runBlocking {
        val departed = ClusterNodeIdentity("sharding-startup-departed", UUID.randomUUID())
        val arriving = ClusterNodeIdentity("sharding-startup-arriving", UUID.randomUUID())
        val remaining = setOf(LOCAL_NODE, PEER_NODE)
        val initial = remaining + departed.nodeId
        val latest = remaining + arriving.nodeId
        val initialRing = ConsistentHasher(150).apply { addNodes(initial) }
        val intermediateRing = ConsistentHasher(150).apply { addNodes(remaining) }
        val latestRing = ConsistentHasher(150).apply { addNodes(latest) }
        val movingTopic = (0..4095).asSequence().map { "overlapping-shard-$it" }.first {
            initialRing.getNode(it) == departed.nodeId &&
                intermediateRing.getNode(it) == LOCAL_NODE &&
                latestRing.getNode(it) == arriving.nodeId
        }
        val localTopic = (0..1023).asSequence().map { "stable-shard-$it" }.first {
            initialRing.getNode(it) == LOCAL_NODE &&
                intermediateRing.getNode(it) == LOCAL_NODE &&
                latestRing.getNode(it) == LOCAL_NODE
        }
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val keyQueries = AtomicInteger()
        withSharding(queryKeys = {
            keyQueries.incrementAndGet()
            linkedSetOf(movingTopic, localTopic)
        }, queryShard = { shardKey ->
            if (shardKey == movingTopic) {
                entered.complete(Unit)
                check(release.await(5, TimeUnit.SECONDS)) { "Previous shard details query was not released" }
            }
            restoredSubscriptions().map { it.copy(topicFilter = shardKey) }
        }, initialMembers = initial, release = { release.countDown() }) {
            deploy()
            val first = leave(departed, remaining)
            withTimeout(5_000) { entered.await() }

            val second = join(arriving, latest)
            release.countDown()
            withTimeout(5_000) {
                first.join()
                second.join()
            }

            assertEquals(emptySet<String>(), querySubscribers(movingTopic).fieldNames(),
                "The superseded shard read must not install a subscription now assigned to the joining member")
            val subscribers = querySubscribers(localTopic)
            assertEquals(setOf(PEER_NODE), subscribers.fieldNames(), "The latest rebuild must retain valid routes")
            assertEquals(setOf("restored-client-a", "restored-client-b"),
                subscribers.getJsonArray(PEER_NODE).map { it as String }.toSet())
            assertTrue(keyQueries.get() >= 3, "The active rebuild must make a fresh read for the latest membership")
        }
    }

    @Test
    fun `deployment waits for the initial shard keys recovery query`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val queryFinished = AtomicBoolean(false)
        withSharding(queryKeys = {
            entered.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS)) { "Initial shard keys query was not released" }
            queryFinished.set(true)
            emptySet()
        }, release = { release.countDown() }) {
            val deployment = beginDeployment()
            withTimeout(5_000) { entered.await() }

            // The physical storage query is entered and its latch is still closed.
            assertNull(withTimeoutOrNull(150) { deployment.coAwait() },
                "Sharding deployment must remain pending until initial shard recovery finishes")
            assertFalse(deployment.isComplete, "A blocked recovery query cannot produce a ready deployment")
            assertFalse(queryFinished.get())

            release.countDown()
            val id = withTimeout(5_000) { deployment.coAwait() }

            assertTrue(queryFinished.get())
            assertTrue(id in vertx.deploymentIDs(), "Successful empty recovery must allow deployment to finish")
        }
    }

    @Test
    fun `initial shard keys failure rolls back resources and a new deployment restores subscribers`() = runBlocking {
        val queryFailure = IllegalStateException("initial shard keys query failed")
        val keyQueries = AtomicInteger()
        val shardQueries = AtomicInteger()
        withSharding(queryKeys = {
            if (keyQueries.incrementAndGet() == 1) throw queryFailure
            setOf("sensors")
        }, queryShard = { shardKey ->
            assertEquals("sensors", shardKey)
            shardQueries.incrementAndGet()
            restoredSubscriptions()
        }) {
            val rejected = runCatching { deploy() }

            assertStartupFailure(rejected, queryFailure)
            assertTrue(clusterStopped.get(), "Failed startup must release its cluster listener")
            assertFalse(Application.isSharding)
            assertRegistryContainsOnlyExistingHandlers()
            assertNoShardingHandlers()
            assertEquals(0, shardQueries.get(), "A failed keys query must not begin loading a shard")

            deploy()
            val subscribers = withTimeout(5_000) {
                vertx.eventBus().request<JsonObject>(EventBusAddress.findSubscribersAddr(LOCAL_NODE),
                    "sensors/room-7/temperature").coAwait().body()
            }

            assertEquals(setOf(PEER_NODE), subscribers.fieldNames())
            assertEquals(setOf("restored-client-a", "restored-client-b"),
                subscribers.getJsonArray(PEER_NODE).map { it as String }.toSet())
            assertEquals(2, keyQueries.get(), "A fresh deployment must perform its own recovery")
            assertEquals(1, shardQueries.get(), "Restored subscribers must be available without another storage query")
            assertFalse(clusterStopped.get(), "The fresh deployment must own a new cluster listener lease")
            assertTrue(Application.isSharding)
        }
    }

    @Test
    fun `deployment also waits for the owned shard details recovery query`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val queryFinished = AtomicBoolean(false)
        withSharding(queryKeys = { setOf("sensors") }, queryShard = { shardKey ->
            assertEquals("sensors", shardKey)
            entered.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS)) { "Initial shard details query was not released" }
            queryFinished.set(true)
            restoredSubscriptions()
        }, release = { release.countDown() }) {
            val deployment = beginDeployment()
            withTimeout(5_000) { entered.await() }

            assertNull(withTimeoutOrNull(150) { deployment.coAwait() },
                "Sharding deployment must await all owned shard details before becoming ready")
            assertFalse(deployment.isComplete)
            assertFalse(queryFinished.get())

            release.countDown()
            withTimeout(5_000) { deployment.coAwait() }

            assertTrue(queryFinished.get())
            assertRestoredSubscribers()
        }
    }

    @Test
    fun `initial shard details failure rolls back all acquired resources`() = runBlocking {
        val queryFailure = IllegalStateException("initial shard details query failed")
        withSharding(queryKeys = { setOf("sensors") }, queryShard = { throw queryFailure }) {
            val rejected = runCatching { deploy() }

            assertStartupFailure(rejected, queryFailure)
            assertTrue(clusterStopped.get())
            assertFalse(Application.isSharding)
            assertRegistryContainsOnlyExistingHandlers()
            assertNoShardingHandlers()
        }
    }

    @Test
    fun `completed deployment immediately queries and forwards using restored shard subscriptions`() = runBlocking {
        val keyQueries = AtomicInteger()
        val shardQueries = AtomicInteger()
        withSharding(queryKeys = {
            check(keyQueries.incrementAndGet() == 1) { "Routing must not hide missing recovery with another keys query" }
            setOf("sensors")
        }, queryShard = { shardKey ->
            assertEquals("sensors", shardKey)
            check(shardQueries.incrementAndGet() == 1) { "Routing must not hide missing recovery with another details query" }
            restoredSubscriptions()
        }) {
            deploy()

            assertRestoredSubscribers()
            assertRestoredForwarding()

            assertEquals(1, keyQueries.get())
            assertEquals(1, shardQueries.get())
        }
    }

    @ParameterizedTest(name = "phase={0}, eventually succeeds={1}")
    @CsvSource("keys,true", "keys,false", "details,true", "details,false")
    fun `initial topology recovery awaits success or propagates its terminal failure`(phase: String, succeeds: Boolean) = runBlocking {
        val topologyFailure = IllegalStateException("Topology was changed during initial shard recovery")
        val keyQueries = AtomicInteger()
        val shardQueries = AtomicInteger()
        withSharding(queryKeys = {
            val attempt = keyQueries.incrementAndGet()
            if (phase == "keys" && (!succeeds || attempt == 1)) throw topologyFailure
            setOf("sensors")
        }, queryShard = { shardKey ->
            assertEquals("sensors", shardKey)
            val attempt = shardQueries.incrementAndGet()
            if (phase == "details" && (!succeeds || attempt == 1)) throw topologyFailure
            restoredSubscriptions()
        }) {
            val deployment = runCatching { deploy() }

            if (succeeds) {
                assertTrue(deployment.isSuccess, "Transient topology failures must still restore initial routing")
                assertEquals(if (phase == "keys") 2 else 1, keyQueries.get())
                assertEquals(if (phase == "details") 2 else 1, shardQueries.get())
                assertRestoredSubscribers()
            } else {
                assertStartupFailure(deployment, topologyFailure)
                assertEquals(if (phase == "keys") 3 else 1, keyQueries.get())
                assertEquals(if (phase == "details") 3 else 0, shardQueries.get())
                assertTrue(clusterStopped.get())
                assertFalse(Application.isSharding)
                assertRegistryContainsOnlyExistingHandlers()
                assertNoShardingHandlers()
            }
        }
    }

    @ParameterizedTest(name = "first callback fails={0}")
    @ValueSource(booleans = [false, true])
    fun `initial recovery waits for the callback rebalance and then performs its own load`(firstCallbackFails: Boolean) = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val keyQueries = AtomicInteger()
        val shardQueries = AtomicInteger()
        val callbackFailure = IllegalStateException("prior runtime callback recovery failed")
        var firstCallback: Job? = null
        withSharding(queryKeys = {
            if (keyQueries.incrementAndGet() == 1) {
                entered.complete(Unit)
                check(release.await(5, TimeUnit.SECONDS)) { "Prior callback query was not released" }
                if (firstCallbackFails) throw callbackFailure
                emptySet()
            } else {
                setOf("sensors")
            }
        }, queryShard = { shardKey ->
            assertEquals("sensors", shardKey)
            shardQueries.incrementAndGet()
            restoredSubscriptions()
        }, onStart = { firstCallback = refresh(CoroutineStart.UNDISPATCHED) }, release = { release.countDown() }) {
            val deployment = beginDeployment()
            withTimeout(5_000) { entered.await() }

            assertNull(withTimeoutOrNull(150) { deployment.coAwait() },
                "An occupied rebalance lock must not let initial recovery report ready")
            assertFalse(deployment.isComplete)
            assertEquals(1, keyQueries.get(), "The initial recovery must wait for the callback's physical query")

            release.countDown()
            withTimeout(5_000) { deployment.coAwait() }
            val callback = requireNotNull(firstCallback)
            withTimeout(5_000) { callback.join() }

            assertFalse(callback.isCancelled, "A runtime round handles its own storage failure")
            assertEquals(2, keyQueries.get(), "Initial recovery must perform its own query after acquiring the lock")
            assertEquals(1, shardQueries.get())
            assertRestoredSubscribers()
        }
    }

    @Test
    fun `startup rollback preserves the shard query cause and exposes cluster cleanup failure`() = runBlocking {
        val queryFailure = IllegalStateException("initial shard recovery failed before cleanup")
        val closeFailure = IllegalArgumentException("cluster listener stop failed")
        withSharding(queryKeys = { throw queryFailure }, stopFailure = closeFailure) {
            val rejected = runCatching { deploy() }

            val failure = assertStartupFailure(rejected, queryFailure, allowSuppressed = true)
            val suppressed = generateSequence(failure) { it.cause }.flatMap { it.suppressed.asSequence() }.toList()
            assertTrue(suppressed.any { cleanup -> generateSequence(cleanup) { it.cause }.any { it === closeFailure } },
                "Startup failure must retain cluster cleanup failure as suppressed evidence")
            assertTrue(clusterStopped.get())
            assertFalse(Application.isSharding)
            assertRegistryContainsOnlyExistingHandlers()
            assertNoShardingHandlers()
        }
    }

    @Test
    fun `broker lifecycle shutdown waits for initial Sharding recovery before closing storage`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val queryFinished = AtomicBoolean(false)
        withSharding(queryKeys = {
            entered.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS)) { "Closing shard recovery query was not released" }
            queryFinished.set(true)
            emptySet()
        }, release = { release.countDown() }) {
            every { storage.stopAsyncListeners() } answers {
                assertTrue(queryFinished.get(), "Storage listeners must outlive the physical startup query")
                assertTrue(clusterStopped.get())
                assertRegistryContainsOnlyExistingHandlers()
                listenersStopped.set(true)
            }
            every { storage.shutdown() } answers {
                assertTrue(queryFinished.get(), "Storage must outlive initial shard recovery")
                assertTrue(clusterStopped.get())
                assertRegistryContainsOnlyExistingHandlers()
                assertFalse(Application.isSharding)
                assertTrue(listenersStopped.get())
                assertTrue(vertx.deploymentIDs().isEmpty(), "All deployments must stop before storage closes")
                storageClosed.set(true)
            }
            val fixture = this
            val owner = object : CoroutineVerticle() {
                private lateinit var childId: String
                private var control: MessageConsumer<JsonObject>? = null

                override suspend fun start() {
                    childId = fixture.beginDeployment().coAwait()
                    control = vertx.eventBus().localConsumer<JsonObject>(MainVerticle.SHUTDOWN_ADDRESS).handler { message ->
                        launch {
                            try {
                                if (childId in vertx.deploymentIDs()) vertx.undeploy(childId).coAwait()
                                message.reply(null)
                            } catch (failure: Exception) {
                                message.fail(500, failure.message ?: "Sharding child shutdown failed")
                            }
                        }
                    }
                    control?.completion()?.coAwait()
                }

                override suspend fun stop() {
                    withContext(NonCancellable) { control?.unregister()?.coAwait() }
                }
            }
            val ownerDeployment = beginDeployment(owner)
            val lifecycle = BrokerLifecycle(vertx, storage, ownerDeployment)
            val closingScope = CoroutineScope(SupervisorJob() + Dispatchers.Default)
            var closing: Deferred<Unit>? = null
            var testFailure: Throwable? = null
            try {
                withTimeout(5_000) { entered.await() }
                val shutdown = closingScope.async { lifecycle.shutdown() }
                closing = shutdown

                assertNull(withTimeoutOrNull(150) { shutdown.await(); true },
                    "Broker shutdown must await the deployment that owns initial Sharding recovery")
                assertFalse(shutdown.isCompleted)
                assertFalse(queryFinished.get())
                assertFalse(listenersStopped.get())
                assertFalse(storageClosed.get())

                release.countDown()
                withTimeout(5_000) { shutdown.await() }

                assertTrue(queryFinished.get())
                assertTrue(clusterStopped.get())
                assertTrue(listenersStopped.get())
                assertTrue(storageClosed.get())
                assertRegistryContainsOnlyExistingHandlers()
                assertFalse(Application.isSharding)
                assertTrue(vertx.deploymentIDs().isEmpty())
            } catch (failure: Throwable) {
                testFailure = failure
                throw failure
            } finally {
                // Release before joining the external lifecycle, including on assertion failure.
                release.countDown()
                val cleanupFailure = withContext(NonCancellable) {
                    runCatching { closing?.await() }.exceptionOrNull()
                }
                closingScope.cancel()
                if (cleanupFailure != null && cleanupFailure !== testFailure) {
                    if (testFailure != null) testFailure.addSuppressed(cleanupFailure) else throw cleanupFailure
                }
            }
        }
    }

    @ParameterizedTest(name = "cancel entered {0} query")
    @ValueSource(strings = ["keys", "details"])
    fun `undeploy drains an owned query and cancellation prevents starting the next read`(phase: String) = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val queryFinished = AtomicBoolean(false)
        val keyQueries = AtomicInteger()
        val shardQueries = AtomicInteger()
        withSharding(queryKeys = {
            if (keyQueries.incrementAndGet() == 1) {
                emptySet()
            } else {
                if (phase == "keys") {
                    entered.complete(Unit)
                    check(release.await(5, TimeUnit.SECONDS)) { "Runtime keys query was not released" }
                    queryFinished.set(true)
                }
                linkedSetOf("sensors", "devices")
            }
        }, queryShard = { shardKey ->
            val attempt = shardQueries.incrementAndGet()
            check(phase == "details" && attempt == 1) { "Cancellation must prevent starting the next physical read" }
            assertEquals("sensors", shardKey)
            entered.complete(Unit)
            check(release.await(5, TimeUnit.SECONDS)) { "Runtime details query was not released" }
            queryFinished.set(true)
            restoredSubscriptions()
        }, release = { release.countDown() }) {
            val deployment = deploy()
            val callback = refresh()
            withTimeout(5_000) { entered.await() }
            val undeploying = vertx.undeploy(deployment)

            assertNull(withTimeoutOrNull(150) { undeploying.coAwait(); true },
                "Undeploy must await the entered physical query after cancelling its callback")
            assertFalse(queryFinished.get())

            release.countDown()
            withTimeout(5_000) { undeploying.coAwait() }

            assertTrue(queryFinished.get())
            assertTrue(callback.isCompleted)
            assertTrue(callback.isCancelled)
            assertEquals(2, keyQueries.get())
            assertEquals(if (phase == "details") 1 else 0, shardQueries.get(),
                "A cancelled owner must not start another storage operation")
            assertTrue(clusterStopped.get())
            assertFalse(Application.isSharding)
            assertRegistryContainsOnlyExistingHandlers()
            assertNoShardingHandlers()
        }
    }

    @Test
    fun `a busy runtime rebalance skips a concurrent callback without another storage query`() = runBlocking {
        val entered = CompletableDeferred<Unit>()
        val release = CountDownLatch(1)
        val keyQueries = AtomicInteger()
        val shardQueries = AtomicInteger()
        withSharding(queryKeys = {
            val attempt = keyQueries.incrementAndGet()
            check(attempt <= 2) { "A busy runtime callback must skip its recovery query" }
            if (attempt == 2) {
                entered.complete(Unit)
                check(release.await(5, TimeUnit.SECONDS)) { "Runtime rebalance query was not released" }
            }
            setOf("sensors")
        }, queryShard = {
            shardQueries.incrementAndGet()
            restoredSubscriptions()
        }, release = { release.countDown() }) {
            deploy()
            val first = refresh()
            withTimeout(5_000) { entered.await() }
            val skipped = refresh()
            withTimeout(1_000) { skipped.join() }

            assertTrue(skipped.isCompleted)
            assertFalse(skipped.isCancelled)
            assertFalse(first.isCompleted)
            assertEquals(2, keyQueries.get(), "The busy callback must not start another keys query")

            release.countDown()
            withTimeout(5_000) { first.join() }

            assertEquals(2, keyQueries.get())
            assertEquals(2, shardQueries.get())
            assertRestoredSubscribers()
        }
    }

    private suspend fun withSharding(
        queryKeys: () -> Set<String>,
        queryShard: (String) -> List<SubscriptionAggInfo> = { emptyList() },
        queryPersistentFilters: () -> Map<SessionIdentity, Set<String>> = { emptyMap() },
        onStart: Sharding.() -> Unit = {},
        stopFailure: Throwable? = null,
        initialMembers: Set<String> = setOf(LOCAL_NODE),
        nodeBoots: () -> Map<String, UUID>? = { null },
        release: () -> Unit = {},
        test: suspend Sharding.() -> Unit
    ) {
        val vertx = Vertx.vertx()
        val storage = mockk<StorageManager>()
        val subscriptions = mockk<SubscriptionStorage>()
        val sessions = mockk<OwnedSessionStorage>(relaxed = true)
        val cluster = mockk<ClusterEventListener>()
        val registry = HandlerRegistry()
        val sharding = Sharding(vertx, storage, cluster, registry, initialMembers)
        val originalSharding = Application.isSharding
        var applicationMocked = false
        var testFailure: Throwable? = null
        try {
            mockkObject(Application)
            applicationMocked = true
            every { Application.nodeId } returns LOCAL_NODE
            every { Application.storageManager } returns storage
            every { Application.config } returns TaiyiConfig.fromJson(JsonObject())
            every { Application.shardKeyGenerator } returns ShardingKeyGenerator()
            every { Application.handlerRegistry } returns registry
            every { storage.subscriptionStorage } returns subscriptions
            every { storage.ownedSessionStorage } returns sessions
            every { sessions.persistentSubscriptionFilters() } answers { queryPersistentFilters() }
            every { storage.registerAsyncListener(any(), any()) } returns AutoCloseable { }
            every { cluster.getCurrentNodeId() } returns LOCAL_NODE
            every { cluster.getClusterNodeBoots() } answers { nodeBoots() }
            every { cluster.getClusterNodes() } answers { sharding.members.get() }
            every { cluster.start(any(), any(), any()) } answers {
                sharding.clusterStopped.set(false)
                sharding.ownerScope = firstArg()
                sharding.onNodeJoined = secondArg()
                sharding.onNodeLeft = thirdArg()
                sharding.onStart()
            }
            coEvery { cluster.stop() } answers {
                sharding.clusterStopped.set(true)
                stopFailure?.let { throw it }
            }
            every { subscriptions.getAllShardKeys() } answers { queryKeys() }
            every { subscriptions.getSubscriptionsAggByShardKey(any()) } answers { queryShard(firstArg()) }
            every { storage.stopAsyncListeners() } answers { sharding.listenersStopped.set(true) }
            every { storage.shutdown() } answers { sharding.storageClosed.set(true) }
            vertx.eventBus().registerDefaultCodec(TransmissiblePublishMessage::class.java, TransmissiblePublishMessageCodec())
            val peer = vertx.eventBus().consumer<TransmissiblePublishMessage>(EventBusAddress.distributeMessageAddr(PEER_NODE))
                .handler { message ->
                    sharding.receivedCount.incrementAndGet()
                    sharding.received.complete(message.body())
                    if (message.replyAddress() != null) message.replySuccess()
                }
            peer.completion().coAwait()

            withTimeout(15_000) { sharding.test() }
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            release()
            val cleanupFailure = try {
                withContext(NonCancellable) {
                    runCatching {
                        sharding.settleDeployments()
                        sharding.closeRuntime().coAwait()
                    }.exceptionOrNull()
                }
            } finally {
                if (applicationMocked) unmockkObject(Application)
                Application.isSharding = originalSharding
            }
            if (cleanupFailure != null) {
                if (testFailure != null) testFailure.addSuppressed(cleanupFailure) else throw cleanupFailure
            }
        }
    }

    private class Sharding(val vertx: Vertx, val storage: StorageManager, private val cluster: ClusterEventListener,
        val registry: HandlerRegistry, initialMembers: Set<String>) {
        val clusterStopped = AtomicBoolean(false)
        val listenersStopped = AtomicBoolean(false)
        val storageClosed = AtomicBoolean(false)
        val members = AtomicReference(initialMembers)
        val receivedCount = AtomicInteger()
        val received = CompletableDeferred<TransmissiblePublishMessage>()
        lateinit var ownerScope: CoroutineScope
        lateinit var onNodeJoined: suspend (com.wind.taiyi.verticles.sharding.ClusterNodeIdentity) -> Unit
        lateinit var onNodeLeft: suspend (ClusterNodeIdentity) -> Unit
        private val existingSubscribe = mockk<StepHandler<MqttSubscribeMessage>>(relaxed = true)
        private val existingUnsubscribe = mockk<StepHandler<MqttUnsubscribeMessage>>(relaxed = true)
        private val deployments = CopyOnWriteArrayList<CompletableDeferred<Unit>>()
        private var closing: Future<Void>? = null

        init {
            registry.register(MessageType.SUBSCRIBE, existingSubscribe)
            registry.register(MessageType.UNSUBSCRIBE, existingUnsubscribe)
        }

        suspend fun deploy(): String = withTimeout(10_000) { beginDeployment().coAwait() }

        fun refresh(start: CoroutineStart = CoroutineStart.DEFAULT): Job = ownerScope.launch(start = start) {
            onNodeJoined(ClusterNodeIdentity(LOCAL_NODE, java.util.UUID.randomUUID()))
        }

        fun leave(node: ClusterNodeIdentity, remaining: Set<String>): Job {
            members.set(remaining)
            return ownerScope.launch { onNodeLeft(node) }
        }

        suspend fun join(node: ClusterNodeIdentity, latest: Set<String>): Job {
            val dispatched = CompletableDeferred<Unit>()
            members.set(latest)
            val callback = ownerScope.launch {
                // Execute the callback on the Verticle context through its first suspension.
                launch(start = CoroutineStart.UNDISPATCHED) { onNodeJoined(node) }
                dispatched.complete(Unit)
            }
            withTimeout(5_000) { dispatched.await() }
            return callback
        }

        suspend fun publishWithConfirmation(envelope: TransmissiblePublishMessage) = vertx.eventBus()
            .request<JsonObject>(EventBusAddress.distributeMessageAddr("local"), envelope,
                DeliveryOptions().setLocalOnly(true).setSendTimeout(2_000)).coAwait().parseResponse()

        suspend fun querySubscribers(topic: String): JsonObject = withTimeout(5_000) {
            vertx.eventBus().request<JsonObject>(EventBusAddress.findSubscribersAddr(LOCAL_NODE), topic).coAwait().body()
        }

        fun beginDeployment(verticle: Verticle = SubscriptionShardingVerticle(cluster)): Future<String> =
            vertx.deployVerticle(verticle).also { deployment ->
                val settled = CompletableDeferred<Unit>()
                // Register before shutdown can terminate the deployment's context.
                deployment.onComplete { settled.complete(Unit) }
                deployments.add(settled)
            }

        suspend fun settleDeployments() {
            var index = 0
            while (index < deployments.size) {
                val settled = deployments[index++]
                // A failed startup is a legitimate result; await its settlement only.
                withTimeout(10_000) { settled.await() }
            }
        }

        fun closeRuntime(): Future<Void> = closing ?: vertx.close().also { closing = it }

        suspend fun assertRestoredSubscribers() {
            val subscribers = querySubscribers("sensors/room-7/temperature")
            assertEquals(setOf(PEER_NODE), subscribers.fieldNames())
            assertEquals(setOf("restored-client-a", "restored-client-b"),
                subscribers.getJsonArray(PEER_NODE).map { it as String }.toSet())
        }

        suspend fun assertRestoredForwarding() {
            val publish = MqttPublishMessageImpl(42, MqttQoS.AT_LEAST_ONCE, false, false,
                "sensors/room-7/temperature", Buffer.buffer("restored-temperature=21"), MqttProperties.NO_PROPERTIES)
            val message = TransmissiblePublishMessage(clientId = "publisher-before-restart", nodeId = LOCAL_NODE,
                actualTopic = "sensors/room-7/temperature", timestamp = 123456789L, message = publish, sequence = 17L)
            vertx.eventBus().send(EventBusAddress.distributeMessageAddr("local"), message)

            val forwarded = withTimeout(5_000) { received.await() }

            assertEquals(PEER_NODE, forwarded.targetNodeId)
            assertEquals(setOf("restored-client-a", "restored-client-b"), forwarded.subscriberIds)
            assertEquals("sensors/room-7/temperature", forwarded.actualTopic)
            assertEquals("restored-temperature=21", forwarded.message.payload().toString())
            assertEquals("publisher-before-restart", forwarded.clientId)
            assertEquals(LOCAL_NODE, forwarded.nodeId)
        }

        fun assertRegistryContainsOnlyExistingHandlers() {
            assertEquals(listOf(existingSubscribe),
                registry.getRegisteredHandlers<MqttSubscribeMessage>(MessageType.SUBSCRIBE).map { it.handler })
            assertEquals(listOf(existingUnsubscribe),
                registry.getRegisteredHandlers<MqttUnsubscribeMessage>(MessageType.UNSUBSCRIBE).map { it.handler })
        }

        suspend fun assertNoShardingHandlers() {
            assertTrue(vertx.deploymentIDs().isEmpty(), "Failed startup must leave no deployments")
            for (address in listOf(
                EventBusAddress.distributeMessageAddr("local"),
                EventBusAddress.routeMessageAddr(LOCAL_NODE),
                EventBusAddress.distributeMessageAddr(LOCAL_NODE),
                EventBusAddress.addSubscriptionAddr(LOCAL_NODE),
                EventBusAddress.removeSubscriptionAddr(LOCAL_NODE),
                EventBusAddress.findSubscribersAddr(LOCAL_NODE)
            )) {
                val rejected = runCatching {
                    vertx.eventBus().request<String>(address, "after-rollback",
                        DeliveryOptions().setSendTimeout(1_000)).coAwait()
                }.exceptionOrNull()
                assertTrue(rejected is ReplyException, "Rollback must unregister $address")
                assertEquals(ReplyFailure.NO_HANDLERS, (rejected as ReplyException).failureType())
            }
        }
    }

    private fun assertStartupFailure(result: Result<String>, expectedCause: Throwable, allowSuppressed: Boolean = false): Throwable {
        assertTrue(result.isFailure, "Initial shard recovery failure must reject deployment")
        val failure = requireNotNull(result.exceptionOrNull())
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.any { it === expectedCause }, "Startup must retain the original storage failure identity")
        assertFalse(causes.any { it is CancellationException }, "Timeout or cancellation cannot replace the expected startup failure")
        if (!allowSuppressed) assertTrue(causes.all { it.suppressed.isEmpty() }, "Expected startup failure must not hide cleanup errors")
        return failure
    }

    private fun restoredSubscriptions(): List<SubscriptionAggInfo> = listOf(
        SubscriptionAggInfo("sensors/+/temperature", PEER_NODE, mutableSetOf("restored-client-a", "restored-client-b")).also { group ->
            group.clientIds.forEach { clientId ->
                group.clientOwners[clientId] = com.wind.taiyi.storage.SessionOwner(clientId, "restored-session", 1,
                    PEER_NODE, java.util.UUID.randomUUID(), "restored-connection")
            }
        }
    )

    companion object {
        private const val LOCAL_NODE = "sharding-startup-barrier-node"
        private const val PEER_NODE = "sharding-startup-peer"
    }
}
