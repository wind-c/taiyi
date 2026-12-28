package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfig
import com.wind.taiyi.storage.OwnedSubscriptionStorage
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SubscriptionRecord
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import java.nio.file.Path
import java.util.UUID

class OwnedSubscriptionStorageTest {
    @TempDir lateinit var workDir: Path

    @Test
    fun `routing reads follow the current session owner instead of retired subscription children`() {
        Ignition.start(configuration()).use { ignite ->
            fun config(name: String) = CacheConfig.fromJson(JsonObject().put("name", name).put("backups", 0))
            val sessions = IgniteOwnedSessionStorage(ignite,
                config(IgniteOwnedSessionStorage.HEADER_CACHE_NAME),
                config(IgniteOwnedSessionStorage.SUBSCRIPTION_CACHE_NAME),
                config(IgniteOwnedSessionStorage.INFLIGHT_CACHE_NAME),
                config(IgniteOwnedSessionStorage.CLEANUP_CACHE_NAME),
                config(IgniteOwnedSessionStorage.PUBLICATION_CACHE_NAME))
            val routing = OwnedSubscriptionStorage(sessions)
            fun request(nodeId: String, clean: Boolean = false) = SessionConnectRequest(
                "route-device", nodeId, UUID.randomUUID(), UUID.randomUUID().toString(), 5, clean, 0xFFFFFFFFL
            )
            val first = sessions.activate(sessions.beginConnect(request("node-a")))
            val subscription = SubscriptionRecord("ignored", first.owner.clientId, "sensors/+", 1, "ignored", "sensors")
            sessions.subscribe(first.owner, listOf(subscription))

            assertEquals(mapOf("sensors/+" to setOf("route-device")), routing.getAllSubscriptions())
            assertEquals(setOf("node-a"), routing.getNodeIdsByTopic("sensors/temperature"))
            assertEquals(setOf("sensors"), routing.getAllShardKeys())
            assertEquals(first.owner, routing.getSubscriptionsByShardKey("sensors").single().sessionOwner)
            assertEquals(setOf("route-device"), routing.getSubscriptionsByTopicNode("other").single().clientIds)

            sessions.disconnect(first.owner)
            sessions.completeDisconnection(first.owner)
            assertTrue(routing.getAllSubscriptions().isEmpty(), "Offline session state is retained without routing to its old connection")
            assertEquals(first.owner, routing.getSubscriptionsByClient(first.owner.clientId).single().sessionOwner)
            val restored = sessions.activate(sessions.beginConnect(request("node-b")))
            assertTrue(restored.sessionPresent)
            assertTrue(routing.getSubscriptionsByNode("node-a").isEmpty())
            assertEquals(restored.owner, routing.getSubscriptionsByNode("node-b").single().sessionOwner)
            sessions.disconnect(restored.owner)
            sessions.completeDisconnection(restored.owner)
            val clean = sessions.activate(sessions.beginConnect(request("node-c", clean = true)))
            assertFalse(clean.sessionPresent)
            assertTrue(routing.getAllSubscriptions().isEmpty(), "Retired child KV must not resurrect a reset session")
            assertThrows(UnsupportedOperationException::class.java) { routing.removeSubscriptionsByClient(clean.owner.clientId) }
            assertThrows(UnsupportedOperationException::class.java) { routing.batchAddSubscriptions(clean.owner.clientId, emptyList()) }
        }
    }

    private fun configuration() = IgniteConfiguration().apply {
        setIgniteInstanceName("owned-routing-${UUID.randomUUID()}")
        setConsistentId("owned-routing-test")
        setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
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
        setClientConnectorConfiguration(null)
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
}
