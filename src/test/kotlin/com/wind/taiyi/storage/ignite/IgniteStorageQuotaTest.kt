package com.wind.taiyi.storage.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.codec.JsonPublishMessage
import com.wind.taiyi.common.PublicationExtensions
import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.StorageLimits
import com.wind.taiyi.exception.StorageQuotaDimension
import com.wind.taiyi.exception.StorageQuotaExceededException
import com.wind.taiyi.exception.StorageQuotaResource
import com.wind.taiyi.storage.PublishAclRule
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SubscribeAclRule
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import com.wind.taiyi.utils.MetricsCollector
import com.wind.taiyi.verticles.ruleengine.rule.RuleConfig
import io.micrometer.core.instrument.simple.SimpleMeterRegistry
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.net.ServerSocket
import java.nio.file.Files
import java.nio.file.Path
import java.time.Clock
import java.time.Instant
import java.time.ZoneId
import java.time.ZoneOffset
import java.util.UUID

class IgniteStorageQuotaTest {
    @TempDir
    lateinit var workDir: Path

    @Test
    fun `retained quotas enforce entries bytes overwrite deltas and release capacity`() = withIgnite { ignite ->
        val first = message("a", "one")
        val second = message("b", "two")
        val maxBytes = charge("a", first) + charge("b", second) + 10L
        val limits = StorageLimits(retainedMessagesMaxEntries = 2, retainedMessagesMaxBytes = maxBytes)
        val manager = IgniteStorageManager(ignite, safeConfigurations(), limits)
        val storage = manager.retainedMessageStorage

        storage.saveRetainedMessage("a", first)
        storage.saveRetainedMessage("b", second)
        val countFailure = assertThrows(StorageQuotaExceededException::class.java) {
            storage.saveRetainedMessage("c", message("c", "three"))
        }
        assertEquals(StorageQuotaResource.RETAINED_MESSAGES, countFailure.resource)
        assertEquals(StorageQuotaDimension.ENTRIES, countFailure.dimension)
        assertEquals(2L, countFailure.current)
        assertEquals(3L, countFailure.requested)
        assertEquals(2L, countFailure.limit)
        assertNull(storage.getRetainedMessage("c"))

        val oversized = message("a", "01234567890123456789")
        val byteFailure = assertThrows(StorageQuotaExceededException::class.java) {
            storage.saveRetainedMessage("a", oversized)
        }
        assertEquals(StorageQuotaDimension.BYTES, byteFailure.dimension)
        assertEquals(maxBytes, byteFailure.limit)
        assertEquals("one", requireNotNull(storage.getRetainedMessage("a")).message.payload().toString())

        storage.saveRetainedMessage("a", message("a", "x"))
        assertEquals("x", requireNotNull(storage.getRetainedMessage("a")).message.payload().toString())
        assertTrue(storage.removeRetainedMessage("b"))
        storage.saveRetainedMessage("c", message("c", "three"))
        assertEquals("three", requireNotNull(storage.getRetainedMessage("c")).message.payload().toString())
    }

    @Test
    fun `retained batch rolls back on quota exhaustion and expiry releases capacity`() = withIgnite { ignite ->
        val limits = StorageLimits(retainedMessagesMaxEntries = 2, retainedMessagesMaxBytes = 1024)
        val manager = IgniteStorageManager(ignite, safeConfigurations(), limits)
        val storage = manager.retainedMessageStorage

        val rejected = mapOf(
            "batch/1" to message("batch/1", "one"),
            "batch/2" to message("batch/2", "two"),
            "batch/3" to message("batch/3", "three")
        )
        val failure = assertThrows(StorageQuotaExceededException::class.java) {
            storage.saveRetainedMessageBatch(rejected)
        }
        assertEquals(StorageQuotaResource.RETAINED_MESSAGES, failure.resource)
        assertEquals(StorageQuotaDimension.ENTRIES, failure.dimension)
        assertTrue(rejected.keys.all { storage.getRetainedMessage(it) == null })

        val accepted = mapOf(
            "batch/1" to message("batch/1", "one"),
            "batch/2" to message("batch/2", "two")
        )
        storage.saveRetainedMessageBatch(accepted)
        storage.removeRetainedMessageBatch(accepted.keys)

        val expiring = message("expiry/read", "old", expirySeconds = 0)
        storage.saveRetainedMessage("expiry/read", expiring)
        assertNull(storage.getRetainedMessage("expiry/read"))
        storage.saveRetainedMessageBatch(accepted)
        assertNotNull(storage.getRetainedMessage("batch/2"))
    }

    @Test
    fun `retained maintenance expiry releases quota capacity`() = withIgnite { ignite ->
        val clock = MutableClock(10_000L)
        val configs = safeConfigurations()
        val ledger = IgniteQuotaLedger.initialize(ignite, configs,
            StorageLimits(retainedMessagesMaxEntries = 1, retainedMessagesMaxBytes = 1024))
        val storage = IgniteRetainedMessageStorage(ignite, configs.retainedMessages, clock, ledger)
        storage.saveRetainedMessage("expiry/maintenance", message("expiry/maintenance", "old", expirySeconds = 1))
        assertThrows(StorageQuotaExceededException::class.java) {
            storage.saveRetainedMessage("live", message("live", "new"))
        }
        clock.nowMillis = 12_000L

        val result = storage.openMaintenance().use { it.step(10) }

        assertEquals(1, result.removed)
        storage.saveRetainedMessage("live", message("live", "new"))
        assertEquals("new", requireNotNull(storage.getRetainedMessage("live")).message.payload().toString())
    }

    @Test
    fun `config quotas cover rules acls actions and connectors with updates and deletes`() = withIgnite { ignite ->
        val limits = StorageLimits(
            publishAclMaxEntries = 1,
            subscribeAclMaxEntries = 1,
            rulesMaxEntries = 1,
            actionConfigsMaxEntries = 1,
            connectorConfigsMaxEntries = 1
        )
        val manager = IgniteStorageManager(ignite, safeConfigurations(), limits)

        val rule1 = RuleConfig("rule-1", "Rule 1", "SELECT * FROM x", emptyList(), topicFilter = "a/#")
        assertTrue(manager.ruleStorage.saveRule(rule1))
        assertTrue(manager.ruleStorage.saveRule(rule1.copy(name = "Rule 1 updated")))
        assertEquals("Rule 1 updated", requireNotNull(manager.ruleStorage.getRule("rule-1")).name)
        val ruleFailure = assertThrows(StorageQuotaExceededException::class.java) {
            manager.ruleStorage.saveRule(rule1.copy(ruleId = "rule-2"))
        }
        assertEquals(StorageQuotaResource.RULES, ruleFailure.resource)
        assertEquals(1L, ruleFailure.current)
        assertEquals(2L, ruleFailure.requested)
        assertTrue(manager.ruleStorage.deleteRule("rule-1"))
        assertTrue(manager.ruleStorage.saveRule(rule1.copy(ruleId = "rule-2", name = "Rule 2")))
        assertTrue(manager.ruleStorage.updateRule("rule-2",
            rule1.copy(ruleId = "rule-2", name = "Rule 2 updated")))
        assertEquals("Rule 2 updated", requireNotNull(manager.ruleStorage.getRule("rule-2")).name)

        val connectorParams = mapOf("url" to "http://127.0.0.1:1/unused")
        val connector1 = ConnectorConfig("conn-1", "Connector 1", ConnectorType.HTTP, connectorParams)
        assertTrue(manager.connectorConfigStorage.saveConnectorConfig(connector1))
        assertTrue(manager.connectorConfigStorage.saveConnectorConfig(
            ConnectorConfig("conn-1", "Connector 1 updated", ConnectorType.HTTP, connectorParams)))
        val connectorFailure = assertThrows(StorageQuotaExceededException::class.java) {
            manager.connectorConfigStorage.saveConnectorConfig(
                ConnectorConfig("conn-2", "Connector 1", ConnectorType.HTTP, connectorParams))
        }
        assertEquals(StorageQuotaResource.CONNECTOR_CONFIGS, connectorFailure.resource)
        assertTrue(manager.connectorConfigStorage.deleteConnectorConfig("conn-1"))
        assertTrue(manager.connectorConfigStorage.saveConnectorConfig(
            ConnectorConfig("conn-2", "Connector 2", ConnectorType.HTTP, connectorParams)))
        assertTrue(manager.connectorConfigStorage.updateConnectorConfig("conn-2",
            ConnectorConfig("conn-2", "Connector 2 updated", ConnectorType.HTTP, connectorParams)))
        assertEquals("Connector 2 updated",
            requireNotNull(manager.connectorConfigStorage.getConnectorConfig("conn-2")).name)

        val action1 = ActionConfig("action-1", "Action 1", ActionType.MESSAGE_FORWARD, "conn-2", emptyMap(),
            executionMode = ExecutionMode.SEQUENTIAL)
        assertTrue(manager.actionConfigStorage.saveActionConfig(action1))
        assertTrue(manager.actionConfigStorage.saveActionConfig(
            ActionConfig("action-1", "Action 1 updated", ActionType.MESSAGE_FORWARD, "conn-2", emptyMap(),
                executionMode = ExecutionMode.SEQUENTIAL)))
        val actionFailure = assertThrows(StorageQuotaExceededException::class.java) {
            manager.actionConfigStorage.saveActionConfig(
                ActionConfig("action-2", "Action 2", ActionType.MESSAGE_FORWARD, "conn-2", emptyMap(),
                    executionMode = ExecutionMode.SEQUENTIAL))
        }
        assertEquals(StorageQuotaResource.ACTION_CONFIGS, actionFailure.resource)
        assertTrue(manager.actionConfigStorage.deleteActionConfig("action-1"))
        assertTrue(manager.actionConfigStorage.saveActionConfig(
            ActionConfig("action-2", "Action 2", ActionType.MESSAGE_FORWARD, "conn-2", emptyMap(),
                executionMode = ExecutionMode.SEQUENTIAL)))
        assertTrue(manager.actionConfigStorage.updateActionConfig("action-2",
            ActionConfig("action-2", "Action 2 updated", ActionType.MESSAGE_FORWARD, "conn-2", emptyMap(),
                executionMode = ExecutionMode.SEQUENTIAL)))
        assertEquals("Action 2 updated",
            requireNotNull(manager.actionConfigStorage.getActionConfig("action-2")).name)

        val publish1 = PublishAclRule("client-1", "sensors/#", true, id = "client-1:sensors/#")
        manager.publishAclStorage.saveAclRule(publish1)
        manager.publishAclStorage.saveAclRule(publish1.copy(allowed = false))
        assertFalse(requireNotNull(manager.publishAclStorage.getAclRule("client-1", "sensors/#")).allowed)
        assertTrue(manager.publishAclStorage.updateAclRule("client-1", "sensors/#", true))
        assertTrue(requireNotNull(manager.publishAclStorage.getAclRule("client-1", "sensors/#")).allowed)
        val publishFailure = assertThrows(StorageQuotaExceededException::class.java) {
            manager.publishAclStorage.saveAclRule(PublishAclRule("client-2", "sensors/#", true,
                id = "client-2:sensors/#"))
        }
        assertEquals(StorageQuotaResource.PUBLISH_ACL, publishFailure.resource)
        assertTrue(manager.publishAclStorage.removeAclRule("client-1", "sensors/#"))
        manager.publishAclStorage.saveAclRule(PublishAclRule("client-2", "sensors/#", true,
            id = "client-2:sensors/#"))

        val subscribe1 = SubscribeAclRule("client-1", "sensors/+", true, id = "client-1:sensors/+")
        manager.subscribeAclStorage.saveAclRule(subscribe1)
        val subscribeFailure = assertThrows(StorageQuotaExceededException::class.java) {
            manager.subscribeAclStorage.saveAclRule(SubscribeAclRule("client-2", "sensors/+", true,
                id = "client-2:sensors/+"))
        }
        assertEquals(StorageQuotaResource.SUBSCRIBE_ACL, subscribeFailure.resource)
        assertTrue(manager.subscribeAclStorage.removeAclRuleById("client-1:sensors/+"))
        manager.subscribeAclStorage.saveAclRule(SubscribeAclRule("client-2", "sensors/+", true,
            id = "client-2:sensors/+"))
    }

    @Test
    fun `startup bootstraps existing usage refuses over limit data and applies stopped limit changes`() = withIgnite { ignite ->
        val configs = safeConfigurations()
        val directRules = IgniteRuleStorage(ignite, configs.rules)
        assertTrue(directRules.saveRule(RuleConfig("rule-1", "Rule 1", "SELECT * FROM x", emptyList())))
        assertTrue(directRules.saveRule(RuleConfig("rule-2", "Rule 2", "SELECT * FROM x", emptyList())))
        IgniteRetainedMessageStorage(ignite, configs.retainedMessages)
            .saveRetainedMessage("existing/retained", message("existing/retained", "payload"))

        val overLimit = assertThrows(IllegalStateException::class.java) {
            IgniteStorageManager(ignite, configs,
                StorageLimits(retainedMessagesMaxEntries = 1, retainedMessagesMaxBytes = 1024, rulesMaxEntries = 1))
        }
        assertTrue(overLimit.message.orEmpty().contains("rules") && overLimit.message.orEmpty().contains("entries=2"),
            overLimit.message)

        val limits = StorageLimits(retainedMessagesMaxEntries = 1, retainedMessagesMaxBytes = 1024, rulesMaxEntries = 2)
        val manager = IgniteStorageManager(ignite, configs, limits)
        assertThrows(StorageQuotaExceededException::class.java) {
            manager.ruleStorage.saveRule(RuleConfig("rule-3", "Rule 3", "SELECT * FROM x", emptyList()))
        }
        assertTrue(manager.ruleStorage.deleteRule("rule-2"))
        assertTrue(manager.ruleStorage.saveRule(RuleConfig("rule-3", "Rule 3", "SELECT * FROM x", emptyList())))

        val expanded = IgniteStorageManager(ignite, configs, limits.copy(rulesMaxEntries = 3))
        assertTrue(expanded.ruleStorage.saveRule(RuleConfig("rule-4", "Rule 4", "SELECT * FROM x", emptyList())))

        val lowered = assertThrows(IllegalStateException::class.java) {
            IgniteStorageManager(ignite, configs, limits.copy(rulesMaxEntries = 2))
        }
        assertTrue(lowered.message.orEmpty().contains("rules maxEntries=2") &&
            lowered.message.orEmpty().contains("entries=3"), lowered.message)
    }

    @Test
    fun `durable retained publications share the retained quota ledger`() = withIgnite { ignite ->
        val limits = StorageLimits(retainedMessagesMaxEntries = 1, retainedMessagesMaxBytes = 1024)
        val manager = IgniteStorageManager(ignite, safeConfigurations(), limits)
        val owned = manager.ownedSessionStorage
        val node = ignite.cluster().localNode()
        val source = owned.activate(owned.beginConnect(SessionConnectRequest(
            "durable-retained-source", node.consistentId().toString(), manager.nodeBootId,
            "durable-retained-connection", 5, false, 60
        ))).owner
        owned.receiveInboundQos2(source, 11,
            JsonPublishMessage(11, 2, false, true, "durable/retained", "durable-payload".toByteArray()),
            PublicationExtensions.EMPTY)
        owned.releaseInboundQos2(source, 11)
        val work = owned.openMaintenance().use {
            it.claimDuePublications(System.currentTimeMillis(), 1_000, 8, 60_000).items.single()
        }
        assertTrue(owned.applyRetainedPublication(work))
        assertEquals("durable-payload", requireNotNull(
            manager.retainedMessageStorage.getRetainedMessage("durable/retained")).message.payload().toString())

        val failure = assertThrows(StorageQuotaExceededException::class.java) {
            manager.retainedMessageStorage.saveRetainedMessage("ordinary/retained",
                message("ordinary/retained", "ordinary-payload"))
        }
        assertEquals(StorageQuotaResource.RETAINED_MESSAGES, failure.resource)
        assertEquals(1L, failure.limit)
        assertTrue(manager.retainedMessageStorage.removeRetainedMessage("durable/retained"))
        manager.retainedMessageStorage.saveRetainedMessage("ordinary/retained",
            message("ordinary/retained", "ordinary-payload"))
    }

    @Test
    fun `quota ledger counters survive a persistent Ignite restart`() {
        val configs = safeConfigurations()
        val limits = StorageLimits(retainedMessagesMaxEntries = 2, retainedMessagesMaxBytes = 1024, rulesMaxEntries = 1)
        val discoveryPort = freePort()
        val communicationPort = freePort()
        val persistentRoot = workDir.resolve("persistent")
        Files.createDirectories(persistentRoot)
        fun persistentConfiguration() = IgniteConfiguration().apply {
            setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
            setIgniteInstanceName("storage-quota-persistent")
            setConsistentId("storage-quota-persistent")
            setWorkDirectory(persistentRoot.toString())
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
                setLocalPort(discoveryPort)
                setLocalPortRange(0)
                setIpFinder(TcpDiscoveryVmIpFinder().setAddresses(listOf("127.0.0.1:$discoveryPort")))
            })
            setCommunicationSpi(TcpCommunicationSpi().apply {
                setLocalPort(communicationPort)
                setLocalPortRange(0)
            })
            setDataStorageConfiguration(DataStorageConfiguration().apply {
                setStoragePath(persistentRoot.resolve("db").toString())
                setWalPath(persistentRoot.resolve("wal").toString())
                setWalArchivePath(persistentRoot.resolve("wal-archive").toString())
                setWalSegmentSize(4 * 1024 * 1024)
                setWalSegments(3)
                setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                    setInitialSize(64L * 1024 * 1024)
                    setMaxSize(256L * 1024 * 1024)
                    setPersistenceEnabled(true)
                })
            })
        }

        var first: Ignite? = null
        try {
            first = Ignition.start(persistentConfiguration()).also {
                if (it.cluster().state() != ClusterState.ACTIVE) it.cluster().state(ClusterState.ACTIVE)
            }
            val firstManager = IgniteStorageManager(first, configs, limits)
            firstManager.retainedMessageStorage.saveRetainedMessage("restart/retained",
                message("restart/retained", "persisted-payload"))
            assertTrue(firstManager.ruleStorage.saveRule(
                RuleConfig("restart-rule-1", "Restart rule", "SELECT * FROM x", emptyList())))
            assertThrows(StorageQuotaExceededException::class.java) {
                firstManager.ruleStorage.saveRule(
                    RuleConfig("restart-rule-2", "Restart rule 2", "SELECT * FROM x", emptyList()))
            }
            firstManager.shutdown()
            first = null
        } finally {
            runCatching { first?.close() }
        }

        val second = Ignition.start(persistentConfiguration()).also {
            if (it.cluster().state() != ClusterState.ACTIVE) it.cluster().state(ClusterState.ACTIVE)
        }
        try {
            val manager = IgniteStorageManager(second, configs, limits)
            assertEquals("persisted-payload", requireNotNull(
                manager.retainedMessageStorage.getRetainedMessage("restart/retained")).message.payload().toString())

            assertTrue(manager.ruleStorage.saveRule(
                RuleConfig("restart-rule-1", "Restart rule updated", "SELECT * FROM x", emptyList())))
            val ruleFailure = assertThrows(StorageQuotaExceededException::class.java) {
                manager.ruleStorage.saveRule(
                    RuleConfig("restart-rule-2", "Restart rule 2", "SELECT * FROM x", emptyList()))
            }
            assertEquals(StorageQuotaResource.RULES, ruleFailure.resource)
            assertEquals(1L, ruleFailure.limit)

            manager.retainedMessageStorage.saveRetainedMessage("restart/second",
                message("restart/second", "second-payload"))
            val retainedFailure = assertThrows(StorageQuotaExceededException::class.java) {
                manager.retainedMessageStorage.saveRetainedMessage("restart/third",
                    message("restart/third", "third-payload"))
            }
            assertEquals(StorageQuotaResource.RETAINED_MESSAGES, retainedFailure.resource)
            assertEquals(2L, retainedFailure.limit)
            assertTrue(manager.retainedMessageStorage.removeRetainedMessage("restart/second"))
            manager.retainedMessageStorage.saveRetainedMessage("restart/third",
                message("restart/third", "third-payload"))
        } finally {
            runCatching { second.close() }
        }
    }

    @Test
    fun `quota rejection records a low cardinal resource metric`() = withIgnite { ignite ->
        val registry = SimpleMeterRegistry()
        val previous = Application.metricsCollector
        Application.metricsCollector = MetricsCollector(registry)
        try {
            val manager = IgniteStorageManager(ignite, safeConfigurations(), StorageLimits(rulesMaxEntries = 1))
            assertTrue(manager.ruleStorage.saveRule(RuleConfig("metric-rule-1", "Rule 1", "SELECT * FROM x", emptyList())))
            assertThrows(StorageQuotaExceededException::class.java) {
                manager.ruleStorage.saveRule(RuleConfig("metric-rule-2", "Rule 2", "SELECT * FROM x", emptyList()))
            }
            val counter = registry.get("taiyi.storage.quota.rejected").tag("resource", "rules").counter()
            assertNotNull(counter)
            assertEquals(1.0, counter.count())
        } finally {
            Application.metricsCollector = previous
        }
    }

    @Test
    fun `startup rejects existing atomic config caches before creating quota metadata`() = withIgnite { ignite ->
        val configs = safeConfigurations()
        IgnitePublishAclStorage(ignite, configs.publishAcl.copy(
            atomicityMode = "ATOMIC", writeSynchronizationMode = "PRIMARY_SYNC"))
        val namesBefore = ignite.cacheNames().toSet()

        val failure = assertThrows(IllegalArgumentException::class.java) {
            IgniteStorageManager(ignite, configs, StorageLimits())
        }

        assertTrue(failure.message.orEmpty().contains("PUBLISH_ACL"), failure.message)
        assertTrue(failure.message.orEmpty().contains("TRANSACTIONAL"), failure.message)
        assertEquals(namesBefore, ignite.cacheNames().toSet())
    }

    private fun safeConfigurations(): CacheConfigurations {
        val json = JsonObject()
        listOf(
            "clients", "sessions", "retainedMessages", "subscriptions", "inflightMessages",
            "loginAuth", "publishAcl", "subscribeAcl", "rules", "actionConfigs", "connectorConfigs"
        ).forEach { name -> json.put(name, JsonObject().put("backups", 0)) }
        json.put("ownedSessions", JsonObject().apply {
            listOf("headers", "subscriptions", "inflight", "cleanup", "publications", "receipts")
                .forEach { name -> put(name, JsonObject().put("backups", 0)) }
        })
        return CacheConfigurations.fromJson(json)
    }

    private fun charge(topic: String, message: MqttPublishMessage): Long =
        RetainedQuotaCharge.bytes(RetainedMessageRecord.fromMessage(topic, message))

    private fun message(topic: String, payload: String, expirySeconds: Int? = null): MqttPublishMessage {
        val properties = if (expirySeconds == null) MqttProperties() else MqttProperties().apply {
            add(MqttProperties.IntegerProperty(0x02, expirySeconds))
        }
        return MqttPublishMessage.create(1, MqttQoS.AT_LEAST_ONCE, false, true, topic,
            Buffer.buffer(payload), properties)
    }

    private fun withIgnite(block: (Ignite) -> Unit) {
        val configuration = IgniteConfiguration().apply {
            setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
            setIgniteInstanceName("storage-quota-${UUID.randomUUID()}")
            setConsistentId("storage-quota-test")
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
                    setInitialSize(64L * 1024 * 1024)
                    setMaxSize(128L * 1024 * 1024)
                    setPersistenceEnabled(false)
                })
            })
        }
        Ignition.start(configuration).use(block)
    }

    private fun freePort(): Int = ServerSocket(0).use { it.localPort }

    private class MutableClock(var nowMillis: Long) : Clock() {
        override fun getZone(): ZoneId = ZoneOffset.UTC
        override fun withZone(zone: ZoneId): Clock = this
        override fun instant(): Instant = Instant.ofEpochMilli(nowMillis)
        override fun millis(): Long = nowMillis
    }
}
