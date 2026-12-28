package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.storage.CacheName
import io.vertx.core.json.JsonObject
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.CacheConfiguration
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
import java.util.concurrent.CopyOnWriteArrayList

class IgniteBatchCacheInitTest {
    @TempDir
    lateinit var workDir: Path

    @Test
    fun `IgniteStorageManager creates all missing caches in a single getOrCreateCaches batch and skips batch on reopen`() =
        withIgnite { ignite ->
            val batchCalls = CopyOnWriteArrayList<List<String>>()
            val singleMissingCalls = CopyOnWriteArrayList<String>()
            val observed = observeCacheCreation(ignite, batchCalls, singleMissingCalls)
            val configs = safeConfigurations()

            val first = IgniteStorageManager(observed, configs)
            assertEquals(1, batchCalls.size, "Cold start should batch-create all missing caches in a single PME")
            assertEquals(
                setOf(
                    CacheName.SESSION_HEADERS_V2,
                    CacheName.SESSION_SUBSCRIPTIONS_V2,
                    CacheName.SESSION_INFLIGHT_V2,
                    CacheName.SESSION_CLEANUP_V2,
                    CacheName.PUBLICATIONS_V1,
                    CacheName.INBOUND_QOS2_RECEIPTS_V1,
                    CacheName.RETAINED_MESSAGES,
                    CacheName.LOGIN_AUTH,
                    CacheName.PUBLISH_ACL,
                    CacheName.SUBSCRIBE_ACL,
                    CacheName.RULES,
                    CacheName.ACTION_CONFIGS,
                    CacheName.CONNECTOR_CONFIGS,
                    CacheName.RETAINED_QUOTA_V1,
                    CacheName.CONFIG_QUOTA_V1
                ),
                batchCalls.single().toSet()
            )
            assertTrue(
                singleMissingCalls.isEmpty(),
                "No cache should require a separate dynamic PME after batch creation: $singleMissingCalls"
            )
            first.checkReadiness()

            batchCalls.clear()
            singleMissingCalls.clear()

            val reopened = IgniteStorageManager(observed, configs)
            assertTrue(batchCalls.isEmpty(), "Reopening an initialized cluster must not invoke getOrCreateCaches")
            assertTrue(singleMissingCalls.isEmpty(), "Reopening must not dynamically create missing caches")
            reopened.checkReadiness()
        }

    @Test
    fun `IgniteStorageManager rejects unsafe loginAuth config before creating any cache`() = withIgnite { ignite ->
        val safe = safeConfigurations()
        val unsafe = safe.copy(loginAuth = safe.loginAuth.copy(writeSynchronizationMode = "PRIMARY_SYNC"))
        val namesBefore = ignite.cacheNames().toSet()

        val failure = assertThrows(IllegalArgumentException::class.java) {
            IgniteStorageManager(ignite, unsafe)
        }

        assertTrue(failure.message.orEmpty().contains("LOGIN_AUTH"), failure.message)
        assertEquals(namesBefore, ignite.cacheNames().toSet(), "Rejected loginAuth preflight must not create any caches")
    }

    private fun observeCacheCreation(
        delegate: Ignite,
        batchCalls: MutableList<List<String>>,
        singleMissingCalls: MutableList<String>
    ): Ignite = Proxy.newProxyInstance(
        Ignite::class.java.classLoader,
        arrayOf(Ignite::class.java)
    ) { _, method, args ->
        when (method.name) {
            "getOrCreateCaches" -> {
                @Suppress("UNCHECKED_CAST")
                val configs = args[0] as Collection<CacheConfiguration<*, *>>
                batchCalls += configs.map { it.name }
            }
            "getOrCreateCache" -> {
                val name = when (val first = args?.firstOrNull()) {
                    is CacheConfiguration<*, *> -> first.name
                    is String -> first
                    else -> null
                }
                if (name != null && name !in delegate.cacheNames()) {
                    singleMissingCalls += name
                }
            }
        }
        try {
            if (args == null) method.invoke(delegate) else method.invoke(delegate, *args)
        } catch (ex: java.lang.reflect.InvocationTargetException) {
            throw ex.targetException
        }
    } as Ignite

    private fun safeConfigurations(): CacheConfigurations {
        val json = JsonObject()
        listOf(
            "clients", "sessions", "retainedMessages", "subscriptions", "inflightMessages",
            "loginAuth", "publishAcl", "subscribeAcl", "rules", "actionConfigs", "connectorConfigs"
        ).forEach { name ->
            json.put(name, JsonObject().put("backups", 0))
        }
        json.put("ownedSessions", JsonObject().apply {
            listOf("headers", "subscriptions", "inflight", "cleanup", "publications", "receipts").forEach { name ->
                put(name, JsonObject().put("backups", 0))
            }
        })
        return CacheConfigurations.fromJson(json)
    }

    private fun withIgnite(block: (Ignite) -> Unit) {
        val configuration = IgniteConfiguration().apply {
            setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
            setIgniteInstanceName("batch-cache-init-${UUID.randomUUID()}")
            setConsistentId("batch-cache-init-test")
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
