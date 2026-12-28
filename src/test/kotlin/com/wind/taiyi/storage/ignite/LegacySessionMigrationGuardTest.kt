package com.wind.taiyi.storage.ignite

import com.wind.taiyi.storage.CacheName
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
import org.junit.jupiter.api.Assertions.assertDoesNotThrow
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Path
import java.util.UUID

class LegacySessionMigrationGuardTest {
    @TempDir
    lateinit var workDir: Path

    @ParameterizedTest
    @ValueSource(strings = [CacheName.SESSIONS, CacheName.SUBSCRIPTIONS, CacheName.INFLIGHT_MESSAGES, CacheName.CLIENTS, CacheName.SESSION_WILLS_V2])
    fun `legacy session records block activation without deleting or interpreting any data`(cacheName: String): Unit = withIgnite { ignite ->
        val cache = ignite.getOrCreateCache(CacheConfiguration<String, String>(cacheName))
        cache.put("legacy-device", "opaque legacy value with unknown protocol and expiry unit")

        val failure = assertThrows(IllegalStateException::class.java) { LegacySessionMigrationGuard.requireReady(ignite) }

        assertTrue(failure.message.orEmpty().contains(cacheName))
        assertTrue(failure.message.orEmpty().contains("migration", ignoreCase = true))
        assertEquals("opaque legacy value with unknown protocol and expiry unit", cache.get("legacy-device"))
        assertEquals(1, cache.size())
    }

    @Test
    fun `an empty legacy namespace is accepted without creating caches or touching v2 records`(): Unit = withIgnite { ignite ->
        ignite.getOrCreateCache(CacheConfiguration<String, String>(CacheName.SESSION_HEADERS_V2)).put("new-device", "v2")
        val names = ignite.cacheNames().toSet()

        assertDoesNotThrow { LegacySessionMigrationGuard.requireReady(ignite) }

        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals("v2", ignite.cache<String, String>(CacheName.SESSION_HEADERS_V2).get("new-device"))
    }

    @ParameterizedTest
    @ValueSource(ints = [0, 1, 2])
    fun `a server without the current writer schema advertisement cannot join the owned namespace`(version: Int): Unit = withIgnite(version) { ignite ->
        val failure = assertThrows(IllegalStateException::class.java) {
            LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
        }
        assertTrue(failure.message.orEmpty().contains(ignite.cluster().localNode().id().toString()))
        assertTrue(failure.message.orEmpty().contains("writer", ignoreCase = true))
    }

    @Test
    fun `a server explicitly advertising the current writer schema is compatible`(): Unit = withIgnite { ignite ->
        assertDoesNotThrow { LegacySessionMigrationGuard.requireCompatibleMembers(ignite) }
    }

    @Test
    fun `a version 5 server cannot activate ordered outbound storage`(): Unit = withIgnite(5) { ignite ->
        val legacy = ignite.getOrCreateCache(CacheConfiguration<String, String>(CacheName.SESSIONS))
        val source = "opaque version 5 session whose outbound order cannot be inferred"
        legacy.put("legacy-device", source)
        val names = ignite.cacheNames().toSet()
        val boot = ignite.cluster().localNode().id().toString()

        val compatibility = assertThrows(IllegalStateException::class.java) {
            LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
        }
        val readiness = assertThrows(IllegalStateException::class.java) {
            LegacySessionMigrationGuard.requireReady(ignite)
        }

        listOf(compatibility, readiness).forEach { failure ->
            assertTrue(failure.message.orEmpty().contains(boot), failure.message)
            assertTrue(failure.message.orEmpty().contains("schema=5"), failure.message)
        }
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(source, legacy.get("legacy-device"))
        assertEquals(1, legacy.size())
    }

    @ParameterizedTest
    @ValueSource(ints = [0, 1, 2])
    fun `a legacy client writer blocks compatibility and readiness without changing its records`(version: Int): Unit =
        withClient(version) { server, client ->
            val legacy = client.getOrCreateCache(CacheConfiguration<String, String>(CacheName.SESSIONS))
            val source = "opaque legacy value with unknown protocol and expiry unit"
            legacy.put("legacy-device", source)
            val names = server.cacheNames().toSet()
            val clientBoot = client.cluster().localNode().id().toString()

            val compatibility = assertThrows(IllegalStateException::class.java) {
                LegacySessionMigrationGuard.requireCompatibleMembers(server)
            }
            val readiness = assertThrows(IllegalStateException::class.java) {
                LegacySessionMigrationGuard.requireReady(server)
            }

            listOf(compatibility, readiness).forEach { failure ->
                assertTrue(failure.message.orEmpty().contains(clientBoot), failure.message)
                assertTrue(failure.message.orEmpty().contains("schema=${if (version == 0) "missing" else version}"), failure.message)
            }
            assertEquals(names, server.cacheNames().toSet())
            assertEquals(source, legacy.get("legacy-device"))
            assertEquals(1, legacy.size())
        }

    @Test
    fun `a current schema maintenance client is compatible without creating session caches`(): Unit = withClient { server, client ->
        val names = server.cacheNames().toSet()

        listOf(server, client).forEach { node ->
            assertDoesNotThrow { LegacySessionMigrationGuard.requireCompatibleMembers(node) }
            assertDoesNotThrow { LegacySessionMigrationGuard.requireReady(node) }
        }

        assertEquals(names, server.cacheNames().toSet())
    }

    @Test
    fun `a version 5 client writer blocks ordered outbound storage without changing records`(): Unit =
        withClient(5) { server, client ->
            val legacy = client.getOrCreateCache(CacheConfiguration<String, String>(CacheName.SESSIONS))
            val source = "opaque version 5 session whose outbound order cannot be inferred"
            legacy.put("legacy-device", source)
            val names = server.cacheNames().toSet()
            val clientBoot = client.cluster().localNode().id().toString()

            listOf(server, client).forEach { node ->
                val compatibility = assertThrows(IllegalStateException::class.java) {
                    LegacySessionMigrationGuard.requireCompatibleMembers(node)
                }
                val readiness = assertThrows(IllegalStateException::class.java) {
                    LegacySessionMigrationGuard.requireReady(node)
                }
                listOf(compatibility, readiness).forEach { failure ->
                    assertTrue(failure.message.orEmpty().contains(clientBoot), failure.message)
                    assertTrue(failure.message.orEmpty().contains("schema=5"), failure.message)
                }
                assertEquals(names, node.cacheNames().toSet())
            }
            assertEquals(source, legacy.get("legacy-device"))
            assertEquals(1, legacy.size())
        }

    @Test
    fun `a version 6 server cannot activate atomic retained publication storage`(): Unit = withIgnite(6) { ignite ->
        val legacy = ignite.getOrCreateCache(CacheConfiguration<String, String>(CacheName.SESSIONS))
        val source = "opaque version 6 session without a durable retained mutation marker"
        legacy.put("legacy-device", source)
        val names = ignite.cacheNames().toSet()
        val boot = ignite.cluster().localNode().id().toString()

        val compatibility = assertThrows(IllegalStateException::class.java) {
            LegacySessionMigrationGuard.requireCompatibleMembers(ignite)
        }
        val readiness = assertThrows(IllegalStateException::class.java) {
            LegacySessionMigrationGuard.requireReady(ignite)
        }

        listOf(compatibility, readiness).forEach { failure ->
            assertTrue(failure.message.orEmpty().contains(boot), failure.message)
            assertTrue(failure.message.orEmpty().contains("schema=6"), failure.message)
        }
        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(source, legacy.get("legacy-device"))
        assertEquals(1, legacy.size())
    }

    @Test
    fun `a version 6 client writer blocks atomic retained publication storage without changing records`(): Unit =
        withClient(6) { server, client ->
            val legacy = client.getOrCreateCache(CacheConfiguration<String, String>(CacheName.SESSIONS))
            val source = "opaque version 6 session without a durable retained mutation marker"
            legacy.put("legacy-device", source)
            val names = server.cacheNames().toSet()
            val clientBoot = client.cluster().localNode().id().toString()

            listOf(server, client).forEach { node ->
                val compatibility = assertThrows(IllegalStateException::class.java) {
                    LegacySessionMigrationGuard.requireCompatibleMembers(node)
                }
                val readiness = assertThrows(IllegalStateException::class.java) {
                    LegacySessionMigrationGuard.requireReady(node)
                }
                listOf(compatibility, readiness).forEach { failure ->
                    assertTrue(failure.message.orEmpty().contains(clientBoot), failure.message)
                    assertTrue(failure.message.orEmpty().contains("schema=6"), failure.message)
                }
                assertEquals(names, node.cacheNames().toSet())
            }
            assertEquals(source, legacy.get("legacy-device"))
            assertEquals(1, legacy.size())
        }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `version 7 writers without outbound byte accounting cannot use owned storage`(clientWriter: Boolean) {
        val verify: (Ignite, Ignite) -> Unit = { server, writer ->
            val legacy = writer.getOrCreateCache(CacheConfiguration<String, String>(CacheName.SESSIONS))
            legacy.put("version-seven-device", "unaccounted outbound bytes")
            val names = server.cacheNames().toSet()
            val boot = writer.cluster().localNode().id().toString()
            for (node in listOf(server, writer).distinct()) {
                val failure = assertThrows(IllegalStateException::class.java) {
                    LegacySessionMigrationGuard.requireReady(node)
                }
                assertTrue(failure.message.orEmpty().contains("schema=7"), failure.message)
                assertTrue(failure.message.orEmpty().contains(boot), failure.message)
                assertEquals(names, node.cacheNames().toSet())
            }
            assertEquals("unaccounted outbound bytes", legacy.get("version-seven-device"))
            assertEquals(1, legacy.size())
        }
        if (clientWriter) withClient(7, verify) else withIgnite(7) { verify(it, it) }
    }

    private fun withClient(
        version: Int = LegacySessionMigrationGuard.SCHEMA_VERSION,
        action: (Ignite, Ignite) -> Unit
    ) = withIgnite { server ->
        val discovery = server.configuration().discoverySpi as TcpDiscoverySpi
        val seeds = discovery.ipFinder.registeredAddresses.map { "${it.address.hostAddress}:${it.port}" }
        withIgnite(version, clientMode = true, seedAddresses = seeds) { client ->
            val expected = setOf(server.cluster().localNode().id(), client.cluster().localNode().id())
            assertTrue(client.cluster().localNode().isClient)
            assertEquals(expected, server.cluster().nodes().map { it.id() }.toSet())
            assertEquals(expected, client.cluster().nodes().map { it.id() }.toSet())
            assertEquals(1, server.cluster().forServers().nodes().size)
            assertEquals(1, server.cluster().forClients().nodes().size)
            action(server, client)
        }
    }

    private fun withIgnite(
        version: Int = LegacySessionMigrationGuard.SCHEMA_VERSION,
        clientMode: Boolean = false,
        seedAddresses: Collection<String> = emptyList(),
        action: (Ignite) -> Unit
    ) {
        val config = IgniteConfiguration().apply {
            setIgniteInstanceName("session-migration-${UUID.randomUUID()}")
            setConsistentId(if (clientMode) "session-migration-client" else "session-migration-test")
            setClientMode(clientMode)
            setWorkDirectory((if (clientMode) workDir.resolve("client") else workDir).toString())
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
                setIpFinder(TcpDiscoveryVmIpFinder(true).setAddresses(seedAddresses))
            })
            if (version != 0) setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to version))
            setDataStorageConfiguration(DataStorageConfiguration().apply {
                setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                    setInitialSize(32L * 1024 * 1024)
                    setMaxSize(64L * 1024 * 1024)
                    setPersistenceEnabled(false)
                })
            })
        }
        Ignition.start(config).use(action)
    }
}
