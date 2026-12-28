package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.common.InflightMessage
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.storage.InboundQos2State
import com.wind.taiyi.storage.InflightDirection
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.storage.SubscribeAclRule
import com.wind.taiyi.storage.ignite.IgniteStorageManager
import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.IgniteLogger
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.java.JavaLogger
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path
import java.util.UUID
import java.util.logging.ConsoleHandler
import java.util.logging.Level
import java.util.logging.Logger

class IgniteCacheIsolationTest {
    @TempDir
    lateinit var workDir: Path

    @ParameterizedTest // 默认及部分配置必须创建独立领域缓存，同键会话和 ACL 不能相互覆盖或删除。
    @ValueSource(booleans = [false, true])
    fun `parsed cache defaults keep session and ACL data and query schemas isolated`(partialConfig: Boolean) {
        val json = if (partialConfig) {
            JsonObject()
                .put("ownedSessions", JsonObject()
                    .put("headers", JsonObject().put("backups", 0))
                    .put("inflight", JsonObject().put("backups", 0)))
                .put("retainedMessages", JsonObject().put("backups", 0))
                .put("subscribeAcl", JsonObject().put("statisticsEnabled", true))
        } else JsonObject()
        val cacheConfigs = CacheConfigurations.fromJson(json)

        withIgnite { ignite ->
            val storage = IgniteStorageManager(ignite, cacheConfigs)
            try {
                assertTrue(ignite.cacheNames().containsAll(setOf(
                    "SESSION_HEADERS_V2", "SESSION_SUBSCRIPTIONS_V2", "SESSION_INFLIGHT_V2",
                    "SESSION_CLEANUP_V2", "PUBLICATIONS_V1", "INBOUND_QOS2_RECEIPTS_V1", "RETAINED_MESSAGES",
                    "LOGIN_AUTH", "PUBLISH_ACL", "SUBSCRIBE_ACL", "RULES", "ACTION_CONFIGS", "CONNECTOR_CONFIGS"
                )), "Every fixed cache name used by storage and listeners must resolve")
                assertFalse(ignite.cacheNames().contains("default-cache"))
                assertTrue(ignite.cacheNames().intersect(setOf("CLIENTS", "SESSIONS", "SUBSCRIPTIONS", "INFLIGHT_MESSAGES")).isEmpty())
                assertQueryContract(ignite, "SUBSCRIBE_ACL", "com.wind.taiyi.storage.SubscribeAclRule")
                assertEquals(if (partialConfig) 0 else 1, cacheConfigs.ownedSessions.headers.backups)
                assertEquals(partialConfig, cacheConfigs.subscribeAcl.statisticsEnabled)

                val sharedKey = "same-session-and-acl-key"
                val node = ignite.cluster().localNode()
                val sessions = storage.ownedSessionStorage
                val owner = sessions.activate(sessions.beginConnect(SessionConnectRequest(
                    sharedKey, node.consistentId().toString(), node.id(), UUID.randomUUID().toString(),
                    5, false, 3600
                ))).owner
                sessions.subscribe(owner, listOf(SubscriptionRecord(
                    sharedKey, sharedKey, "sensors/+", 1, owner.nodeId, "sensors", subscriptionIdentifier = 7
                )))
                InflightDirection.entries.forEach { direction ->
                    val message = InflightMessage(
                        7, MqttPublishMessage.create(7, MqttQoS.EXACTLY_ONCE, false, false,
                            "sensors/temperature", Buffer.buffer(direction.name)),
                        MqttQoS.EXACTLY_ONCE, "sensors/temperature"
                    )
                    if (direction == InflightDirection.INBOUND) sessions.receiveInboundQos2(owner, 7,
                        JsonPublishMessage.from(message.message), PublicationExtensions.EMPTY)
                    else sessions.saveInflight(owner, direction, message)
                }
                val acl = SubscribeAclRule(
                    id = sharedKey,
                    clientId = sharedKey,
                    topicPattern = "sensors/+",
                    allowed = true,
                    createdAt = 300L
                )

                storage.subscribeAclStorage.saveAclRule(acl)

                val snapshot = sessions.snapshot(owner)
                assertEquals(7, snapshot.subscriptions.single().subscriptionIdentifier)
                assertEquals(owner, snapshot.subscriptions.single().sessionOwner)
                assertEquals("INBOUND", String(requireNotNull(snapshot.receipts.single().publication).payload))
                assertEquals("OUTBOUND", snapshot.outbound.single().message.payload().toString())
                assertEquals(acl, storage.subscribeAclStorage.getAclRule(sharedKey, "sensors/+"))
                assertTrue(sessions.unsubscribe(owner, "sensors/+"))
                assertEquals(snapshot.receipts.single().exchangeId, sessions.releaseInboundQos2(owner, 7)?.exchangeId)
                assertEquals("OUTBOUND", sessions.getInflight(owner, InflightDirection.OUTBOUND, 7)?.message?.payload().toString())
                assertTrue(sessions.removeInflight(owner, InflightDirection.OUTBOUND, 7))
                assertTrue(sessions.snapshot(owner).subscriptions.isEmpty())
                assertEquals(InboundQos2State.RELEASED, sessions.getInboundQos2Receipt(owner, 7)?.state)
                assertNull(sessions.getInflight(owner, InflightDirection.OUTBOUND, 7))
                assertEquals(acl, storage.subscribeAclStorage.getAclRule(sharedKey, "sensors/+"))
            } finally {
                storage.stopAsyncListeners()
            }
        }
    }

    private fun assertQueryContract(ignite: Ignite, cacheName: String, valueType: String) {
        val cache = requireNotNull(ignite.cache<String, Any>(cacheName))
        @Suppress("UNCHECKED_CAST")
        val configurationClass = CacheConfiguration::class.java as Class<CacheConfiguration<String, Any>>
        val queryEntity = cache.getConfiguration(configurationClass).queryEntities.single()
        assertEquals("java.lang.String", queryEntity.keyType)
        assertEquals(valueType, queryEntity.valueType)
        assertEquals(cacheName, queryEntity.tableName)
    }

    private fun withIgnite(block: (Ignite) -> Unit) {
        val handler = ConsoleHandler().apply { level = Level.WARNING }
        val logger = Logger.getAnonymousLogger().apply {
            level = Level.ALL
            useParentHandlers = false
            addHandler(handler)
        }
        // 子分类也复用独立日志，避免仓库 JUL root 的 OFF 吞掉原生节点失败原因。
        val igniteLogger = object : JavaLogger(logger, false) {
            override fun getLogger(category: Any?): IgniteLogger = this
        }
        try {
            Ignition.start(igniteConfiguration(igniteLogger)).use(block)
        } finally {
            logger.removeHandler(handler)
            handler.close()
        }
    }

    private fun igniteConfiguration(logger: IgniteLogger): IgniteConfiguration = IgniteConfiguration().apply {
        userAttributes = mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION)
        setIgniteInstanceName("cache-isolation-${UUID.randomUUID()}")
        setGridLogger(logger)
        // 临界错误应让测试失败并关闭节点，不能直接 halt 整个 Gradle test JVM。
        setFailureHandler(StopNodeFailureHandler())
        setWorkDirectory(workDir.toString())
        setLocalHost("127.0.0.1")
        setClusterStateOnStart(ClusterState.ACTIVE)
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
        setDiscoverySpi(TcpDiscoverySpi().apply {
            setLocalAddress("127.0.0.1")
            setIpFinder(TcpDiscoveryVmIpFinder(true))
        })
        setDataStorageConfiguration(DataStorageConfiguration().apply {
            setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                setInitialSize(32L * 1024 * 1024)
                // 默认分区缓存的元数据超过 64 MiB；不启用持久化或预分配 WAL。
                setMaxSize(128L * 1024 * 1024)
                setPersistenceEnabled(false)
            })
        })
    }
}
