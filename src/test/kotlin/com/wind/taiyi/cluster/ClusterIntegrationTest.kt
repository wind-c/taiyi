package com.wind.taiyi.cluster

import com.wind.taiyi.Application
import com.wind.taiyi.codec.EventBusResponse
import com.wind.taiyi.codec.EventBusResponseCodec
import com.wind.taiyi.codec.LocalOnlyMqttPublishMessageCodec
import com.wind.taiyi.codec.SerializablePublishMessage
import com.wind.taiyi.codec.SerializablePublishMessageCodec
import com.wind.taiyi.codec.TransmissiblePublishMessage
import com.wind.taiyi.codec.TransmissiblePublishMessageCodec
import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.CommunicationSpi
import com.wind.taiyi.config.DataRegionConfig
import com.wind.taiyi.config.DataStorageConfig
import com.wind.taiyi.config.DiscoverySpi
import com.wind.taiyi.config.IgniteConfig
import com.wind.taiyi.config.StorageLimits
import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.verticles.ruleengine.rule.EventType
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import com.wind.taiyi.verticles.ruleengine.rule.RuleConditionType
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.buffer.Buffer
import io.vertx.core.eventbus.EventBusOptions
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import io.vertx.mqtt.messages.impl.MqttPublishMessageImpl
import io.vertx.spi.cluster.ignite.IgniteClusterManager
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.junit.jupiter.api.AfterEach
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.BeforeEach
import org.junit.jupiter.api.Tag
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.TestInstance
import org.slf4j.LoggerFactory
import java.util.concurrent.CountDownLatch
import java.util.concurrent.Executors
import java.util.concurrent.TimeUnit
import java.util.concurrent.atomic.AtomicReference
import kotlin.test.assertNotNull
import kotlin.test.assertTrue

/**
 * Cluster integration test - verifies local nodes can start and communicate
 */
@Tag("cluster")
@TestInstance(TestInstance.Lifecycle.PER_METHOD)
class ClusterIntegrationTest {

    private val logger = LoggerFactory.getLogger(ClusterIntegrationTest::class.java)

    private var node1Ignite: Ignite? = null
    private var node2Ignite: Ignite? = null
    private var node1Vertx: Vertx? = null
    private var node2Vertx: Vertx? = null
    private var node1StorageManager: IgniteStorageManager? = null
    private var node2StorageManager: IgniteStorageManager? = null

    @BeforeEach
    fun setup() {
        System.setProperty("java.net.preferIPv4Stack", "true")
    }

    @AfterEach
    fun cleanup() {
        // Vert.x 关闭是异步的，必须先等它完成再关 Ignite，
        // 否则 cluster manager 会在已停止的 Ignite 上操作（IgniteIllegalStateException）。
        runCatching { node2Vertx?.close()?.toCompletionStage()?.toCompletableFuture()?.get(15, TimeUnit.SECONDS) }
        runCatching { node1Vertx?.close()?.toCompletionStage()?.toCompletableFuture()?.get(15, TimeUnit.SECONDS) }
        runCatching { node2StorageManager?.shutdown() }
        runCatching { node1StorageManager?.shutdown() }
        runCatching { node2Ignite?.close() }
        runCatching { node1Ignite?.close() }
    }

    @Test
    fun `two ignite nodes form cluster`() {
        node1Ignite = startIgnite("cluster-node-1")
        assertNotNull(node1Ignite, "Node 1 Ignite should start")

        node2Ignite = startIgnite("cluster-node-2")
        assertNotNull(node2Ignite, "Node 2 Ignite should start")

        // Wait for nodes to discover each other
        Thread.sleep(3000)

        val size1 = node1Ignite!!.cluster().nodes().size
        val size2 = node2Ignite!!.cluster().nodes().size

        logger.info("Node 1 sees $size1 nodes")
        logger.info("Node 2 sees $size2 nodes")

        assertTrue(size1 >= 2, "Node 1 should see at least 2 nodes, but saw $size1")
        assertTrue(size2 >= 2, "Node 2 should see at least 2 nodes, but saw $size2")
    }

    @Test
    fun `clustered vertx instances communicate via eventbus`() {
        node1Ignite = startIgnite("cluster-node-1")
        node2Ignite = startIgnite("cluster-node-2")

        node1Vertx = createClusteredVertx(node1Ignite!!, 15701)
        node2Vertx = createClusteredVertx(node2Ignite!!, 15702)

        registerCodec(node1Vertx!!)
        registerCodec(node2Vertx!!)

        Thread.sleep(2000)

        // Node 2 registers a consumer
        val receivedMessage = AtomicReference<String>(null)
        val latch = CountDownLatch(1)
        node2Vertx!!.eventBus().consumer<String>("cluster.test.message") { msg ->
            receivedMessage.set(msg.body())
            msg.reply("OK")
            latch.countDown()
        }

        // Node 1 sends a message. 消费者注册在集群中是异步传播的，
        // node1 可能尚未看到订阅而直接丢弃首条消息，因此重试直到收到回复。
        val deadline = System.currentTimeMillis() + 10_000
        while (latch.count > 0 && System.currentTimeMillis() < deadline) {
            node1Vertx!!.eventBus().send("cluster.test.message", "hello-from-node1")
            latch.await(500, TimeUnit.MILLISECONDS)
        }

        val received = latch.count == 0L
        assertTrue(received, "Message should be received by node 2 within timeout")
        assertTrue(receivedMessage.get() == "hello-from-node1",
            "Node 2 should receive 'hello-from-node1', got '${receivedMessage.get()}'")
    }

    @Test
    fun `cluster storage manager uses cluster cache configuration`() {
        node1Ignite = startIgnite("cluster-node-1")
        node2Ignite = startIgnite("cluster-node-2")

        Thread.sleep(2000)

        val clusterCacheConfigs = createClusterCacheConfigurations()
        node1StorageManager = IgniteStorageManager(node1Ignite!!, clusterCacheConfigs)
        node2StorageManager = IgniteStorageManager(node2Ignite!!, clusterCacheConfigs)

        // Write from node 1
        node1StorageManager!!.ruleStorage.saveRule(
            RuleConfig(
                ruleId = "cluster-test-rule-1",
                name = "Cluster Test Rule",
                script = "SELECT * FROM test",
                enabled = true,
                actionIds = listOf("action-1"),
                topicFilter = "test/#",
                eventType = EventType.MESSAGE_PUBLISH,
                conditionType = RuleConditionType.SQL
            )
        )

        // Read from node 2 (REPLICATED cache should be available on all nodes)
        Thread.sleep(1000)
        val rule = node2StorageManager!!.ruleStorage.getRule("cluster-test-rule-1")
        assertNotNull(rule, "Node 2 should see the rule written by node 1 (REPLICATED cache)")
        assertTrue(rule.name == "Cluster Test Rule", "Rule name should match")
    }

    @Test
    fun `two nodes enforce one shared quota atomically under concurrent writes`() {
        node1Ignite = startIgnite("quota-node-1")
        node2Ignite = startIgnite("quota-node-2")
        val deadline = System.currentTimeMillis() + 15_000
        while ((node1Ignite!!.cluster().nodes().size < 2 || node2Ignite!!.cluster().nodes().size < 2) &&
            System.currentTimeMillis() < deadline) {
            Thread.sleep(100)
        }
        assertEquals(2, node1Ignite!!.cluster().nodes().size)
        assertEquals(2, node2Ignite!!.cluster().nodes().size)

        val configs = createClusterCacheConfigurations()
        val limits = StorageLimits(
            retainedMessagesMaxEntries = 5,
            retainedMessagesMaxBytes = 1024 * 1024,
            rulesMaxEntries = 5
        )
        node1StorageManager = IgniteStorageManager(node1Ignite!!, configs, limits)
        node2StorageManager = IgniteStorageManager(node2Ignite!!, configs, limits)

        fun executeConcurrently(task: (Int) -> String): List<String> {
            val executor = Executors.newFixedThreadPool(8)
            val start = CountDownLatch(1)
            try {
                val futures = (0 until 8).map { index ->
                    executor.submit<String> {
                        start.await(10, TimeUnit.SECONDS)
                        task(index)
                    }
                }
                start.countDown()
                return futures.map { it.get(30, TimeUnit.SECONDS) }
            } finally {
                executor.shutdownNow()
            }
        }

        val ruleResults = executeConcurrently { index ->
            val manager = if (index % 2 == 0) node1StorageManager!! else node2StorageManager!!
            try {
                val saved = manager.ruleStorage.saveRule(RuleConfig(
                    "quota-rule-$index", "Quota rule $index", "SELECT * FROM x", emptyList(),
                    topicFilter = "quota/$index"
                ))
                if (saved) "saved" else "storage-refused"
            } catch (_: StorageQuotaExceededException) {
                "quota"
            }
        }
        assertEquals(5, ruleResults.count { it == "saved" })
        assertEquals(3, ruleResults.count { it == "quota" })
        assertEquals(5, node1StorageManager!!.ruleStorage.getAllRules().size)

        val retainedResults = executeConcurrently { index ->
            val manager = if (index % 2 == 0) node1StorageManager!! else node2StorageManager!!
            try {
                manager.retainedMessageStorage.saveRetainedMessage("quota/$index",
                    MqttPublishMessage.create(1, MqttQoS.AT_LEAST_ONCE, false, true, "quota/$index",
                        Buffer.buffer("payload-$index"), MqttProperties()))
                "saved"
            } catch (_: StorageQuotaExceededException) {
                "quota"
            }
        }
        assertEquals(5, retainedResults.count { it == "saved" })
        assertEquals(3, retainedResults.count { it == "quota" })
        assertEquals(5, (0 until 8).count { index ->
            node2StorageManager!!.retainedMessageStorage.getRetainedMessage("quota/$index") != null
        })

        val limitChange = assertThrows(IllegalStateException::class.java) {
            IgniteStorageManager(node1Ignite!!, configs, limits.copy(rulesMaxEntries = 6))
        }
        assertTrue(limitChange.message.orEmpty().contains("all cluster nodes to be stopped"), limitChange.message)
    }

    @Test
    fun `single node cluster starts and processes events`() {
        node1Ignite = startIgnite("cluster-single-node")

        node1Vertx = createClusteredVertx(node1Ignite!!, 15701)
        registerCodec(node1Vertx!!)

        val clusterCacheConfigs = createClusterCacheConfigurations()
        node1StorageManager = IgniteStorageManager(node1Ignite!!, clusterCacheConfigs)

        // Test rule engine event flow
        val receivedEvent = AtomicReference<JsonObject>(null)
        val latch = CountDownLatch(1)

        node1Vertx!!.eventBus().consumer<JsonObject>("rule.engine.event") { msg ->
            receivedEvent.set(msg.body())
            latch.countDown()
        }

        val testEvent = JsonObject()
            .put("eventType", "message.publish")
            .put("clientid", "test-client")
            .put("topic", "test/topic")
            .put("payload", "hello")
            .put("node", "cluster-single-node")
            .put("timestamp", System.currentTimeMillis())

        node1Vertx!!.eventBus().publish("rule.engine.event", testEvent)

        val received = latch.await(5, TimeUnit.SECONDS)
        assertTrue(received, "Rule engine event should be received locally")
        assertTrue(receivedEvent.get().getString("clientid") == "test-client",
            "Event should contain correct clientId")
    }

    // ==================== Helper Methods ====================

    private fun startIgnite(nodeId: String): Ignite {
        // IgniteConfigurator uses Application.nodeId for consistentId
        Application.nodeId = nodeId

        val igniteConfig = IgniteConfigurator.createConfiguration(
            IgniteConfig(
                instanceName = "taiyi-cluster-$nodeId",
                clientMode = false,
                peerClassLoadingEnabled = true,
                metricsLogFrequency = 0,
                authenticationEnabled = false,
                discoverySpi = DiscoverySpi(
                    type = "MULTICAST",
                    multicastGroup = "228.10.10.158",
                    ipAddresses = emptyList()
                ),
                communicationSpi = CommunicationSpi(
                    messageQueueLimit = 1024,
                    slowClientQueueLimit = 100
                ),
                dataStorageConfiguration = DataStorageConfig(
                    defaultDataRegionConfiguration = DataRegionConfig(
                        name = "default",
                        initialSize = 268435456,
                        maxSize = 536870912,
                        persistenceEnabled = false,
                        metricsEnabled = false
                    )
                ),
                cacheConfiguration = createClusterCacheConfigurations()
            )
        )

        igniteConfig.consistentId = nodeId

        val ignite = Ignition.start(igniteConfig)
        if (ignite.cluster().state() != ClusterState.ACTIVE) {
            ignite.cluster().state(ClusterState.ACTIVE)
        }
        logger.info("Ignite node $nodeId started, cluster size: ${ignite.cluster().nodes().size}")
        return ignite
    }

    private fun createClusteredVertx(ignite: Ignite, port: Int): Vertx {
        val clusterManager = IgniteClusterManager(ignite)
        val vertxOptions = VertxOptions()
            .setEventBusOptions(EventBusOptions()
                // 绑定地址必须是真实可连接地址：0.0.0.0 会被通告给其他节点，
                // 其他节点无法用 0.0.0.0 建立 eventbus 连接。
                .setHost("127.0.0.1")
                .setPort(port)
                .setSendBufferSize(32768)
                .setReceiveBufferSize(32768)
            )
            .setHAEnabled(true)
            .setHAGroup("__TAIYI__")
            .setQuorumSize(1)

        val vertxRef = AtomicReference<Vertx>()
        val latch = CountDownLatch(1)

        Vertx.builder()
            .with(vertxOptions)
            .withClusterManager(clusterManager)
            .buildClustered()
            .onComplete { result ->
                if (result.succeeded()) {
                    vertxRef.set(result.result())
                    latch.countDown()
                } else {
                    logger.error("Failed to create clustered Vert.x", result.cause())
                    latch.countDown()
                }
            }

        assertTrue(latch.await(30, TimeUnit.SECONDS), "Clustered Vert.x should start within timeout")
        assertNotNull(vertxRef.get(), "Vert.x instance should be created")
        logger.info("Clustered Vert.x started on port $port")
        return vertxRef.get()
    }

    private fun registerCodec(vertx: Vertx) {
        vertx.eventBus().registerDefaultCodec(
            MqttPublishMessageImpl::class.java,
            LocalOnlyMqttPublishMessageCodec()
        )
        vertx.eventBus().registerDefaultCodec(
            TransmissiblePublishMessage::class.java,
            TransmissiblePublishMessageCodec()
        )
        vertx.eventBus().registerDefaultCodec(
            SerializablePublishMessage::class.java,
            SerializablePublishMessageCodec()
        )
        vertx.eventBus().registerDefaultCodec(
            EventBusResponse::class.java,
            EventBusResponseCodec()
        )
    }

    private fun createClusterCacheConfigurations(): CacheConfigurations {
        val replicatedCache = CacheConfig(
            name = "default", cacheMode = "REPLICATED", backups = 1,
            atomicityMode = "ATOMIC", writeSynchronizationMode = "PRIMARY_SYNC",
            statisticsEnabled = false, indexedTypes = emptyList(),
            expiryPolicy = null, evictionPolicy = null
        )

        val partitionedCache = CacheConfig(
            name = "default", cacheMode = "PARTITIONED", backups = 1,
            atomicityMode = "ATOMIC", writeSynchronizationMode = "PRIMARY_SYNC",
            statisticsEnabled = false, indexedTypes = emptyList(),
            expiryPolicy = null, evictionPolicy = null
        )

        val transactionalCache = CacheConfig(
            name = "default", cacheMode = "PARTITIONED", backups = 1,
            atomicityMode = "TRANSACTIONAL", writeSynchronizationMode = "PRIMARY_SYNC",
            statisticsEnabled = false, indexedTypes = emptyList(),
            expiryPolicy = null, evictionPolicy = null
        )

        val replicatedTransactionalCache = CacheConfig(
            name = "default", cacheMode = "REPLICATED", backups = 1,
            atomicityMode = "TRANSACTIONAL", writeSynchronizationMode = "FULL_ASYNC",
            statisticsEnabled = false, indexedTypes = emptyList(),
            expiryPolicy = null, evictionPolicy = null
        )
        val replicatedConfigCache = replicatedTransactionalCache.copy(writeSynchronizationMode = "FULL_SYNC")

        return CacheConfigurations(
            clients = transactionalCache.copy(name = "CLIENTS"),
            sessions = transactionalCache.copy(name = "SESSIONS"),
            subscriptions = replicatedTransactionalCache.copy(name = "SUBSCRIPTIONS"),
            retainedMessages = transactionalCache.copy(name = "RETAINED_MESSAGES", writeSynchronizationMode = "FULL_SYNC"),
            inflightMessages = partitionedCache.copy(name = "INFLIGHT_MESSAGES"),
            loginAuth = replicatedCache.copy(name = "LOGIN_AUTH", writeSynchronizationMode = "FULL_SYNC"),
            publishAcl = replicatedConfigCache.copy(name = "PUBLISH_ACL"),
            subscribeAcl = replicatedConfigCache.copy(name = "SUBSCRIBE_ACL"),
            rules = replicatedConfigCache.copy(name = "RULES"),
            actionConfigs = replicatedConfigCache.copy(name = "ACTION_CONFIGS"),
            connectorConfigs = replicatedConfigCache.copy(name = "CONNECTOR_CONFIGS")
        )
    }
}
