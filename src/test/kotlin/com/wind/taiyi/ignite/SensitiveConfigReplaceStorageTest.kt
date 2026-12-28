package com.wind.taiyi.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.ActionConfigStorage
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.ConnectorConfigStorage
import com.wind.taiyi.storage.ignite.IgniteActionConfigStorage
import com.wind.taiyi.storage.ignite.IgniteConnectorConfigStorage
import com.wind.taiyi.verticles.ruleengine.action.ActionConfig
import com.wind.taiyi.verticles.ruleengine.action.ActionType
import com.wind.taiyi.verticles.ruleengine.action.ExecutionMode
import com.wind.taiyi.verticles.ruleengine.action.RetryConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorConfig
import com.wind.taiyi.verticles.ruleengine.connector.ConnectorType
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.slf4j.Slf4jLogger
import org.apache.ignite.spi.communication.tcp.TcpCommunicationSpi
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import java.io.File
import java.net.ServerSocket
import java.util.UUID
import java.util.concurrent.TimeUnit

class SensitiveConfigReplaceStorageTest : AbstractIgniteTest() {
    override fun getTestSuffix(): String = "sensitive-config-replace"

    @ParameterizedTest
    @CsvSource(
        "connector, ATOMIC, single", "connector, ATOMIC, ordered",
        "connector, TRANSACTIONAL, single", "connector, TRANSACTIONAL, ordered",
        "action, ATOMIC, single", "action, ATOMIC, ordered",
        "action, TRANSACTIONAL, single", "action, TRANSACTIONAL, ordered"
    )
    fun `replacement accepts a read snapshot and rejects stale or deleted snapshots`(
        resource: String, atomicity: String, shape: String
    ) {
        if (resource == "connector") {
            exerciseConnector(IgniteConnectorConfigStorage(ignite, cacheConfig(CacheName.CONNECTOR_CONFIGS, atomicity)),
                shape, "connector-snapshot")
        } else {
            exerciseAction(IgniteActionConfigStorage(ignite, cacheConfig(CacheName.ACTION_CONFIGS, atomicity)),
                shape, "action-snapshot")
        }
    }

    @Test
    fun `replacement compares serialized snapshots at a remote primary owner`() {
        Ignition.start(remoteConfiguration()).use { remote ->
            assertEquals(2, ignite.cluster().forServers().nodes().size)
            // The base fixture activates its persistent node before the second node joins.
            // Both servers must enter the baseline before the second can own partitions.
            ignite.cluster().setBaselineTopology(ignite.cluster().topologyVersion())
            val connectors = IgniteConnectorConfigStorage(ignite, cacheConfig(CacheName.CONNECTOR_CONFIGS, "ATOMIC"))
            val actions = IgniteActionConfigStorage(ignite, cacheConfig(CacheName.ACTION_CONFIGS, "ATOMIC"))
            ignite.cache<String, ConnectorConfig>(CacheName.CONNECTOR_CONFIGS).rebalance().get(10, TimeUnit.SECONDS)
            ignite.cache<String, ActionConfig>(CacheName.ACTION_CONFIGS).rebalance().get(10, TimeUnit.SECONDS)

            exerciseConnector(connectors, "ordered", remoteKey(CacheName.CONNECTOR_CONFIGS, remote))
            exerciseAction(actions, "ordered", remoteKey(CacheName.ACTION_CONFIGS, remote))
        }
    }

    private fun exerciseConnector(storage: ConnectorConfigStorage, shape: String, id: String) {
        val original = ConnectorConfig(id, "Original connector", ConnectorType.HTTP, parameters(shape, "original-secret"))
        assertTrue(storage.saveConnectorConfig(original))
        val snapshot = requireNotNull(storage.getConnectorConfig(id))
        val replacement = ConnectorConfig(id, "Rotated connector", ConnectorType.MYSQL, parameters(shape, "rotated-secret"))

        assertTrue(storage.replaceConnectorConfig(snapshot, replacement))

        val current = requireNotNull(storage.getConnectorConfig(id))
        assertEquals(id, current.id)
        assertEquals("Rotated connector", current.name)
        assertEquals(ConnectorType.MYSQL, current.type)
        assertEquals(parameters(shape, "rotated-secret"), current.configParams)
        assertFalse(storage.replaceConnectorConfig(snapshot, original))
        assertEquals(parameters(shape, "rotated-secret"), requireNotNull(storage.getConnectorConfig(id)).configParams)
        assertTrue(storage.deleteConnectorConfig(id))
        assertFalse(storage.replaceConnectorConfig(current, original))
        assertNull(storage.getConnectorConfig(id), "Conditional replacement must not recreate a deleted configuration")
    }

    private fun exerciseAction(storage: ActionConfigStorage, shape: String, id: String) {
        val original = ActionConfig(id, "Original action", ActionType.MESSAGE_FORWARD, "original-connector",
            parameters(shape, "original-secret"), RetryConfig(), ExecutionMode.SEQUENTIAL)
        assertTrue(storage.saveActionConfig(original))
        val snapshot = requireNotNull(storage.getActionConfig(id))
        val replacement = ActionConfig(id, "Rotated action", ActionType.BATCH_SEND, "rotated-connector",
            parameters(shape, "rotated-secret"), RetryConfig(5, 2_500L, 1.5), ExecutionMode.PARALLEL, false)

        assertTrue(storage.replaceActionConfig(snapshot, replacement))

        val current = requireNotNull(storage.getActionConfig(id))
        assertEquals(id, current.id)
        assertEquals("Rotated action", current.name)
        assertEquals(ActionType.BATCH_SEND, current.type)
        assertEquals("rotated-connector", current.connectorId)
        assertEquals(parameters(shape, "rotated-secret"), current.actionParams)
        assertEquals(RetryConfig(5, 2_500L, 1.5), current.retry)
        assertEquals(ExecutionMode.PARALLEL, current.executionMode)
        assertFalse(current.enabled)
        assertFalse(storage.replaceActionConfig(snapshot, original))
        assertEquals(parameters(shape, "rotated-secret"), requireNotNull(storage.getActionConfig(id)).actionParams)
        assertTrue(storage.deleteActionConfig(id))
        assertFalse(storage.replaceActionConfig(current, original))
        assertNull(storage.getActionConfig(id), "Conditional replacement must not recreate a deleted configuration")
    }

    private fun parameters(shape: String, password: String): Map<String, String> = when (shape) {
        "single" -> mapOf("password" to password)
        "ordered" -> linkedMapOf("url" to "https://example.invalid/$password", "password" to password,
            "api_key" to "$password-key")
        else -> error("Unexpected parameter map shape")
    }

    private fun cacheConfig(name: String, atomicity: String): CacheConfig = CacheConfig.fromJson(JsonObject()
        .put("name", name).put("cacheMode", "PARTITIONED").put("backups", 0)
        .put("atomicityMode", atomicity).put("writeSynchronizationMode", "FULL_SYNC"))

    private fun remoteKey(cacheName: String, remote: Ignite): String {
        val affinity = ignite.affinity<String>(cacheName)
        val id = requireNotNull((0 until 1_024).map { "remote-config-$it" }
            .firstOrNull { affinity.isPrimary(remote.cluster().localNode(), it) }) {
            "The second server must own a partition in $cacheName"
        }
        assertFalse(affinity.isPrimary(ignite.cluster().localNode(), id))
        assertTrue(affinity.isPrimary(remote.cluster().localNode(), id))
        return id
    }

    private fun remoteConfiguration(): IgniteConfiguration = createIgniteConfiguration().apply {
        val remoteDirectory = File(workDir, "remote-node")
        igniteInstanceName = "sensitive-config-remote-${UUID.randomUUID()}"
        consistentId = "sensitive-config-remote"
        workDirectory = remoteDirectory.absolutePath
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
        communicationSpi = TcpCommunicationSpi().setLocalPort(ServerSocket(0).use { it.localPort }).setLocalPortRange(0)
        dataStorageConfiguration = DataStorageConfiguration()
            .setStoragePath(File(remoteDirectory, "db").absolutePath)
            .setWalPath(File(remoteDirectory, "wal").absolutePath)
            .setWalArchivePath(File(remoteDirectory, "wal-archive").absolutePath)
            .setWalSegmentSize(4 * 1024 * 1024)
            .setWalSegments(3)
            .setDefaultDataRegionConfiguration(DataRegionConfiguration()
                .setInitialSize(32L * 1024 * 1024).setMaxSize(128L * 1024 * 1024).setPersistenceEnabled(true))
    }
}
