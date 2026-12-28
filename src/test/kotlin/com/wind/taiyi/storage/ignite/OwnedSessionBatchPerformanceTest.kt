package com.wind.taiyi.storage.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.chain.HandlerRegistry
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.AuthManager
import com.wind.taiyi.common.ClientEvent
import com.wind.taiyi.common.ClientManager
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.InflightStatus
import com.wind.taiyi.common.MqttClient
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.common.SubscriptionTreeManager
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.TaiyiConfig
import com.wind.taiyi.storage.DurablePublication
import com.wind.taiyi.storage.InboundQos2ReceiveItem
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.OwnedSessionStorage
import com.wind.taiyi.storage.PublicationDeliveryBatchItem
import com.wind.taiyi.storage.PublicationDeliveryIdentity
import com.wind.taiyi.storage.PublicationDeliveryResult
import com.wind.taiyi.storage.PublicationDeliveryTarget
import com.wind.taiyi.storage.PublicationPrepareBatchItem
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SessionOutboundCapacityExceededException
import com.wind.taiyi.storage.SessionOwner
import com.wind.taiyi.storage.StorageManager
import com.wind.taiyi.utils.NoOpRateLimiter
import com.wind.taiyi.verticles.transport.MqttMessageProcessor
import io.mockk.every
import io.mockk.mockk
import io.mockk.verify
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Future
import io.vertx.core.Vertx
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import io.vertx.kotlin.coroutines.dispatcher
import io.vertx.mqtt.MqttEndpoint
import io.vertx.mqtt.messages.MqttPublishMessage
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.CoroutineScope
import kotlinx.coroutines.Dispatchers
import kotlinx.coroutines.SupervisorJob
import kotlinx.coroutines.cancel
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.lang.reflect.Proxy
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.CountDownLatch
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicInteger

class OwnedSessionBatchPerformanceTest {
    @TempDir
    lateinit var workDir: Path

    @Test
    fun `saveInflightBatch and removeInflightBatch commit in a single Ignite transaction with atomic byte capacity`() =
        withIgnite { ignite ->
            val txCount = AtomicInteger()
            val observed = countTransactions(ignite, txCount)
            val store = createStorage(observed, maxOutboundBytesPerSession = 201) // 3 * 67 bytes exactly
            val owner = store.activate(store.beginConnect(connectRequest(ignite, "batch-qos1"))).owner

            txCount.set(0)
            val batch = listOf(outboundRecord(1), outboundRecord(2), outboundRecord(3))
            store.saveInflightBatch(owner, InflightDirection.OUTBOUND, batch)
            assertEquals(1, txCount.get(), "saveInflightBatch must commit all records in one Ignite transaction")
            assertEquals(listOf(1, 2, 3), store.snapshot(owner).outbound.map { it.messageId })

            // Exceeding byte budget must roll back atomically without partial writes.
            assertThrows(SessionOutboundCapacityExceededException::class.java) {
                store.saveInflightBatch(owner, InflightDirection.OUTBOUND, listOf(outboundRecord(4)))
            }
            assertEquals(listOf(1, 2, 3), store.snapshot(owner).outbound.map { it.messageId })

            // PUBREC progression batch moves updated packets to the tail in one transaction.
            txCount.set(0)
            store.saveInflightBatch(
                owner,
                InflightDirection.OUTBOUND,
                listOf(
                    outboundRecord(1, MqttQoS.EXACTLY_ONCE, InflightStatus.WAITING_FOR_PUBCOMP),
                    outboundRecord(2, MqttQoS.EXACTLY_ONCE, InflightStatus.WAITING_FOR_PUBCOMP)
                )
            )
            assertEquals(1, txCount.get(), "PUBREC batch update must commit in one Ignite transaction")
            assertEquals(listOf(3, 1, 2), store.snapshot(owner).outbound.map { it.messageId })

            txCount.set(0)
            val removed = store.removeInflightBatch(owner, InflightDirection.OUTBOUND, listOf(1, 2, 99))
            assertEquals(1, txCount.get(), "removeInflightBatch must commit all removals in one Ignite transaction")
            assertEquals(setOf(1, 2), removed)
            assertEquals(listOf(3), store.snapshot(owner).outbound.map { it.messageId })

            // Freed capacity allows two new 67-byte messages.
            store.saveInflightBatch(owner, InflightDirection.OUTBOUND, listOf(outboundRecord(4), outboundRecord(5)))
            assertEquals(listOf(3, 4, 5), store.snapshot(owner).outbound.map { it.messageId })
        }

    @Test
    fun `acceptPublicationDeliveryBatch commits multiple publishers in one transaction and isolates per-item capacity retry`() =
        withIgnite { ignite ->
            val txCount = AtomicInteger()
            val observed = countTransactions(ignite, txCount)
            // Target fits 2 messages (each ~130 bytes with deliveryIdentity) but not 3.
            val store = createStorage(observed, maxOutboundBytesPerSession = 320)
            val targetOwner = store.activate(store.beginConnect(connectRequest(ignite, "batch-sub"))).owner
            val target = PublicationDeliveryTarget(targetOwner.clientId, targetOwner.sessionId, 2, false)

            val works = (1..3).map { idx ->
                val pubOwner = store.activate(store.beginConnect(connectRequest(ignite, "batch-pub-$idx"))).owner
                val receipt = store.receiveInboundQos2(
                    pubOwner,
                    idx,
                    JsonPublishMessage(idx, 2, false, false, "t/$idx", byteArrayOf(idx.toByte())),
                    PublicationExtensions.EMPTY
                )
                requireNotNull(store.releaseInboundQos2(pubOwner, idx, receipt.exchangeId))
                pubOwner.clientId
            }

            val claimed = store.openMaintenance().use { maintenance ->
                works.forEach { maintenance.hintPublisher(it) }
                txCount.set(0)
                val batch = maintenance.claimDuePublications(System.currentTimeMillis(), 32, 16, 30_000L)
                assertEquals(3, batch.items.size, "All hinted publishers should be claimed in one call")
                assertEquals(1, txCount.get(), "Hinted publishers should be claimed in a single batched transaction")
                batch.items
            }

            claimed.forEach { work ->
                assertEquals(listOf(target), store.preparePublicationDeliveries(work, listOf(target)))
            }

            val items = claimed.mapIndexed { idx, work ->
                val packetId = idx + 10
                val outbound = InflightMessage(
                    packetId,
                    work.publication.copy(messageId = packetId, qosLevel = 2).toMqttPublishMessage(),
                    MqttQoS.EXACTLY_ONCE,
                    work.publication.topicName,
                    status = InflightStatus.WAITING_FOR_PUBREC,
                    deliveryIdentity = PublicationDeliveryIdentity(work.publicationId, target.clientId, target.sessionId)
                )
                PublicationDeliveryBatchItem(work, target, targetOwner, outbound)
            }

            txCount.set(0)
            val results = store.acceptPublicationDeliveryBatch(items)
            assertEquals(1, txCount.get(), "acceptPublicationDeliveryBatch must commit all targets in one transaction")
            assertEquals(
                listOf(
                    PublicationDeliveryResult.ACCEPTED,
                    PublicationDeliveryResult.ACCEPTED,
                    PublicationDeliveryResult.RETRY
                ),
                results
            )
            assertEquals(listOf(10, 11), store.snapshot(targetOwner).outbound.map { it.messageId })
        }

    @Test
    fun `handleOutboundAcknowledgements batches contiguous PUBACKs and PUBRECs into batch storage calls`() {
        val vertx = Vertx.vertx()
        val scope = CoroutineScope(SupervisorJob() + Dispatchers.Unconfined)
        val previousConfig = runCatching { Application.config }.getOrNull()
        val previousNodeId = runCatching { Application.nodeId }.getOrNull()
        val previousTree = runCatching { Application.subTreeManager }.getOrNull()
        val previousRegistry = runCatching { Application.handlerRegistry }.getOrNull()
        try {
            Application.config = TaiyiConfig.fromJson(JsonObject())
            Application.nodeId = "ack-batch-test"
            Application.subTreeManager = mockk(relaxed = true)
            Application.handlerRegistry = HandlerRegistry()

            val storage = mockk<StorageManager>(relaxed = true)
            val owned = mockk<OwnedSessionStorage>(relaxed = true)
            every { storage.ownedSessionStorage } returns owned
            every { owned.removeInflightBatch(any(), any(), any()) } answers { thirdArg<List<Int>>().toSet() }
            val endpoint = mockk<MqttEndpoint>(relaxed = true)
            every { endpoint.clientIdentifier() } returns "sub-batch"
            every { endpoint.protocolVersion() } returns 4
            every { endpoint.isConnected } returns true
            every { endpoint.isCleanSession } returns false
            every { endpoint.connectProperties() } returns MqttProperties()
            every { endpoint.will() } returns null
            every { endpoint.publishRelease(any()) } returns endpoint

            val client = MqttClient(endpoint, vertx, NoOpRateLimiter())
            val owner = SessionOwner(client.clientId, "sess", 1, Application.nodeId, UUID.randomUUID(), client.connectionId)
            client.bindSessionOwner(owner, owned)
            (1..3).forEach { id -> client.addInflightMessage(outboundRecord(id, MqttQoS.AT_LEAST_ONCE, InflightStatus.WAITING_FOR_PUBACK)) }
            (4..5).forEach { id -> client.addInflightMessage(outboundRecord(id, MqttQoS.EXACTLY_ONCE, InflightStatus.WAITING_FOR_PUBREC)) }

            val processor = MqttMessageProcessor(vertx, mockk(relaxed = true), mockk<AuthManager>(relaxed = true),
                storage, Application.config.mqtt, scope)
            try {
                runBlocking(vertx.dispatcher()) {
                    processor.handleOutboundAcknowledgements(
                        client,
                        listOf(
                            ClientEvent.PubAck(1),
                            ClientEvent.PubAck(2),
                            ClientEvent.PubAck(3),
                            ClientEvent.PubRec(4, 0),
                            ClientEvent.PubRec(5, 0)
                        )
                    )
                }

                verify(exactly = 1) { owned.removeInflightBatch(owner, InflightDirection.OUTBOUND, listOf(1, 2, 3)) }
                verify(exactly = 0) { owned.removeInflight(any(), any(), any()) }
                verify(exactly = 1) {
                    owned.saveInflightBatch(owner, InflightDirection.OUTBOUND, match { it.map(InflightMessage::messageId) == listOf(4, 5) })
                }
                verify(exactly = 0) { owned.saveInflight(any(), any(), any()) }
                assertEquals(setOf(4, 5), client.getInflightMessages().map { it.messageId }.toSet())
            } finally {
                client.cancelScope()
                processor.clear().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)
            }
        } finally {
            scope.cancel()
            vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)
            previousConfig?.let { Application.config = it }
            previousNodeId?.let { Application.nodeId = it }
            previousTree?.let { Application.subTreeManager = it }
            previousRegistry?.let { Application.handlerRegistry = it }
        }
    }

    @Test
    fun `MqttClient coalesces queued QoS1 outbound publishes into saveInflightBatch`() {
        val vertx = Vertx.vertx()
        try {
            val owned = mockk<OwnedSessionStorage>(relaxed = true)
            val endpoint = mockk<MqttEndpoint>(relaxed = true)
            every { endpoint.clientIdentifier() } returns "pub-coalesce-sub"
            every { endpoint.protocolVersion() } returns 4
            every { endpoint.isConnected } returns true
            every { endpoint.isCleanSession } returns false
            every { endpoint.connectProperties() } returns MqttProperties()
            every { endpoint.will() } returns null
            every { endpoint.publish(any(), any(), any(), any(), any(), any(), any()) } returns Future.succeededFuture(1)

            val firstEntered = CompletableDeferred<Unit>()
            val releaseFirst = CountDownLatch(1)
            val batchSizes = mutableListOf<Int>()
            every { owned.saveInflight(any(), InflightDirection.OUTBOUND, any()) } answers {
                firstEntered.complete(Unit)
                check(releaseFirst.await(5, TimeUnit.SECONDS))
            }
            every { owned.saveInflightBatch(any(), InflightDirection.OUTBOUND, any()) } answers {
                batchSizes += thirdArg<List<InflightMessage>>().size
            }

            val client = MqttClient(endpoint, vertx, NoOpRateLimiter())
            val owner = SessionOwner(client.clientId, "sess", 1, "node", UUID.randomUUID(), client.connectionId)
            client.bindSessionOwner(owner, owned)
            try {
                runBlocking(vertx.dispatcher()) {
                    val f1 = client.publishMessageFuture(publishMsg(1), MqttQoS.AT_LEAST_ONCE)
                    withTimeout(5_000) { firstEntered.await() }
                    // Enqueue 4 more writes while the first save holds outboundWriteMutex.
                    val queued = (2..5).map { client.publishMessageFuture(publishMsg(it), MqttQoS.AT_LEAST_ONCE) }
                    releaseFirst.countDown()
                    Future.all(listOf(f1) + queued).coAwait()
                }
                assertEquals(listOf(4), batchSizes, "Queued QoS 1 writes should coalesce into a single saveInflightBatch")
            } finally {
                releaseFirst.countDown()
                client.cancelScope()
            }
        } finally {
            vertx.close().toCompletionStage().toCompletableFuture().get(10, TimeUnit.SECONDS)
        }
    }

    @Test
    fun `receiveInboundQos2Batch releaseInboundQos2Batch prepareBatch and completeBatch each commit in one Ignite transaction`() =
        withIgnite { ignite ->
            val txCount = AtomicInteger()
            val observed = countTransactions(ignite, txCount)
            val store = createStorage(observed, maxOutboundBytesPerSession = 1024 * 1024)
            val subOwner = store.activate(store.beginConnect(connectRequest(ignite, "qos2-batch-sub"))).owner
            val target = PublicationDeliveryTarget(subOwner.clientId, subOwner.sessionId, 2, false)

            // 1) Same publisher receives 3 QoS 2 PUBLISHes and 3 PUBRELs in 1 tx each.
            val pub1 = store.activate(store.beginConnect(connectRequest(ignite, "qos2-batch-pub-1"))).owner
            val receiveItems = (1..3).map { id ->
                InboundQos2ReceiveItem(
                    id,
                    JsonPublishMessage(id, 2, false, false, "qos2/batch/$id", "payload-$id".toByteArray()),
                    PublicationExtensions.EMPTY,
                    1_000L + id
                )
            }
            txCount.set(0)
            val receipts = store.receiveInboundQos2Batch(pub1, receiveItems)
            assertEquals(1, txCount.get(), "receiveInboundQos2Batch must commit all receipts in one transaction")
            assertEquals(3, receipts.size)
            assertEquals(listOf(1, 2, 3), receipts.map { it.packetId })

            txCount.set(0)
            val released = store.releaseInboundQos2Batch(pub1, listOf(1, 2, 3, 999))
            assertEquals(1, txCount.get(), "releaseInboundQos2Batch must commit all releases in one transaction")
            assertEquals(3, released.take(3).count { it != null })
            assertEquals(null, released[3])

            // 2) Add two more publishers so 3 publications can be claimed, prepared, delivered, and completed in batches.
            val pub2 = store.activate(store.beginConnect(connectRequest(ignite, "qos2-batch-pub-2"))).owner
            val pub3 = store.activate(store.beginConnect(connectRequest(ignite, "qos2-batch-pub-3"))).owner
            listOf(pub2, pub3).forEachIndexed { idx, owner ->
                val pkt = idx + 10
                val r = store.receiveInboundQos2(owner, pkt,
                    JsonPublishMessage(pkt, 2, false, false, "qos2/p/$pkt", byteArrayOf(pkt.toByte())),
                    PublicationExtensions.EMPTY)
                requireNotNull(store.releaseInboundQos2(owner, pkt, r.exchangeId))
            }

            val claimed = store.openMaintenance().use { maintenance ->
                listOf(pub1.clientId, pub2.clientId, pub3.clientId).forEach(maintenance::hintPublisher)
                maintenance.claimDuePublications(System.currentTimeMillis(), 32, 16, 30_000L).items
            }
            assertEquals(3, claimed.size)

            txCount.set(0)
            val prepared = store.preparePublicationDeliveriesBatch(
                claimed.map { PublicationPrepareBatchItem(it, listOf(target)) }
            )
            assertEquals(1, txCount.get(), "preparePublicationDeliveriesBatch must commit all plans in one transaction")
            assertTrue(prepared.all { it == listOf(target) })

            val deliveryItems = claimed.mapIndexed { idx, work ->
                val pktId = 200 + idx
                val outbound = InflightMessage(
                    pktId,
                    work.publication.copy(messageId = pktId, qosLevel = 2).toMqttPublishMessage(),
                    MqttQoS.EXACTLY_ONCE,
                    work.publication.topicName,
                    status = InflightStatus.WAITING_FOR_PUBREC,
                    deliveryIdentity = PublicationDeliveryIdentity(work.publicationId, target.clientId, target.sessionId)
                )
                PublicationDeliveryBatchItem(work, target, subOwner, outbound)
            }
            assertEquals(
                List(3) { PublicationDeliveryResult.ACCEPTED },
                store.acceptPublicationDeliveryBatch(deliveryItems)
            )

            txCount.set(0)
            val completed = store.completePublicationBatch(claimed, System.currentTimeMillis())
            assertEquals(1, txCount.get(), "completePublicationBatch must complete all publications in one transaction")
            assertEquals(listOf(true, true, true), completed)

            // Verify FIFO successor for pub1 (packetId=2) is now immediately claimable.
            val nextClaim = store.openMaintenance().use { maintenance ->
                maintenance.hintPublisher(pub1.clientId)
                maintenance.claimDuePublications(System.currentTimeMillis(), 16, 8, 30_000L).items
            }
            assertEquals(1, nextClaim.size)
            assertEquals(released[1]!!.publicationId, nextClaim.single().publicationId)
        }

    private fun publishMsg(id: Int): MqttPublishMessage =
        MqttPublishMessage.create(id, MqttQoS.AT_LEAST_ONCE, false, false, "a", Buffer.buffer(byteArrayOf(0)), MqttProperties())

    private fun outboundRecord(
        packetId: Int,
        qos: MqttQoS = MqttQoS.AT_LEAST_ONCE,
        status: InflightStatus = InflightStatus.WAITING_FOR_PUBACK
    ) = InflightMessage(
        packetId,
        MqttPublishMessage.create(packetId, qos, false, false, "a", Buffer.buffer(byteArrayOf(0)), MqttProperties()),
        qos,
        "a",
        status = status
    )

    private fun connectRequest(ignite: Ignite, clientId: String) = SessionConnectRequest(
        clientId, "batch-perf-node", ignite.cluster().localNode().id(), UUID.randomUUID().toString(), 5, false, 60
    )

    private fun createStorage(ignite: Ignite, maxOutboundBytesPerSession: Long): IgniteOwnedSessionStorage {
        val owned = CacheConfigurations.fromJson(JsonObject().put("ownedSessions", JsonObject().apply {
            listOf("headers", "subscriptions", "inflight", "cleanup", "publications", "receipts").forEach { name ->
                put(name, JsonObject().put("backups", 0))
            }
        })).ownedSessions
        return IgniteOwnedSessionStorage(
            ignite, owned.headers, owned.subscriptions, owned.inflight, owned.cleanup,
            owned.publications, receiptConfig = owned.receipts,
            maxOutboundBytesPerSession = maxOutboundBytesPerSession
        )
    }

    private fun countTransactions(delegate: Ignite, txCount: AtomicInteger): Ignite {
        val realTxs = delegate.transactions()
        val txProxy = Proxy.newProxyInstance(
            org.apache.ignite.IgniteTransactions::class.java.classLoader,
            arrayOf(org.apache.ignite.IgniteTransactions::class.java)
        ) { _, method, args ->
            if (method.name == "txStart") txCount.incrementAndGet()
            try {
                if (args == null) method.invoke(realTxs) else method.invoke(realTxs, *args)
            } catch (ex: java.lang.reflect.InvocationTargetException) {
                throw ex.targetException
            }
        }
        return Proxy.newProxyInstance(
            Ignite::class.java.classLoader,
            arrayOf(Ignite::class.java)
        ) { _, method, args ->
            if (method.name == "transactions") return@newProxyInstance txProxy
            try {
                if (args == null) method.invoke(delegate) else method.invoke(delegate, *args)
            } catch (ex: java.lang.reflect.InvocationTargetException) {
                throw ex.targetException
            }
        } as Ignite
    }

    private fun withIgnite(block: (Ignite) -> Unit) {
        val configuration = IgniteConfiguration().apply {
            setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
            setIgniteInstanceName("owned-batch-perf-${UUID.randomUUID()}")
            setConsistentId("batch-perf-node")
            setWorkDirectory(workDir.toString())
            setLocalHost("127.0.0.1")
            setClusterStateOnStart(ClusterState.ACTIVE)
            setMetricsLogFrequency(0)
            setFailureHandler(StopNodeFailureHandler())
            setClientConnectorConfiguration(null)
            setPublicThreadPoolSize(2)
            setSystemThreadPoolSize(2)
            setStripedPoolSize(2)
            setQueryThreadPoolSize(2)
            setDataStreamerThreadPoolSize(2)
            setServiceThreadPoolSize(2)
            setUtilityCachePoolSize(2)
            setManagementThreadPoolSize(2)
            setRebalanceThreadPoolSize(1)
            setDiscoverySpi(TcpDiscoverySpi().apply {
                setLocalAddress("127.0.0.1")
                setIpFinder(TcpDiscoveryVmIpFinder(true))
            })
            setDataStorageConfiguration(DataStorageConfiguration().apply {
                setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                    setInitialSize(32L * 1024 * 1024)
                    setMaxSize(128L * 1024 * 1024)
                    setPersistenceEnabled(false)
                })
            })
        }
        Ignition.start(configuration).use(block)
    }
}
