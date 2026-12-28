package com.wind.taiyi.storage.ignite

import org.apache.ignite.Ignite
import org.apache.ignite.IgniteCluster
import org.apache.ignite.IgniteLogger
import org.apache.ignite.Ignition
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.configuration.WALMode
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.logger.java.JavaLogger
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit
import java.util.logging.ConsoleHandler
import java.util.logging.Level
import java.util.logging.Logger

class SessionMigrationStateTest {
    @TempDir
    lateinit var workDir: Path

    @Test
    fun `begin is idempotent and preserves the complete migration binding`() = withIgnite { ignite ->
        val plan = plan("migration-one")

        val first = SessionMigrationStateStore.begin(ignite, plan)
        val resumed = SessionMigrationStateStore.begin(ignite, plan)

        assertEquals(SessionMigrationPhase.PREPARING, first.phase)
        assertEquals(first, resumed)
        assertEquals(first, SessionMigrationStateStore.read(ignite, plan.migrationId))
        assertEquals(plan, first.plan)
    }

    @Test
    fun `conflicting plan cannot reuse a migration id`() = withIgnite { ignite ->
        val plan = plan("migration-conflict")
        SessionMigrationStateStore.begin(ignite, plan)

        val failure = assertThrows(IllegalStateException::class.java) {
            SessionMigrationStateStore.begin(ignite, plan.copy(policyDigest = "f".repeat(64)))
        }
        assertTrue(failure.message!!.contains("binding"))
    }

    @Test
    fun `complete requires verified matching evidence and is idempotent`() = withIgnite { ignite ->
        val plan = plan("migration-complete")
        SessionMigrationStateStore.begin(ignite, plan)

        assertThrows(IllegalArgumentException::class.java) {
            SessionMigrationStateStore.complete(ignite, plan, verification(verified = false))
        }
        assertThrows(IllegalStateException::class.java) {
            SessionMigrationStateStore.complete(
                ignite, plan,
                verification(receiptDigest = "0".repeat(64))
            )
        }

        val complete = SessionMigrationStateStore.complete(ignite, plan, verification())
        assertEquals(SessionMigrationPhase.COMPLETE, complete.phase)
        assertEquals(complete, SessionMigrationStateStore.complete(ignite, plan, verification()))
        assertEquals(complete, SessionMigrationStateStore.begin(ignite, plan))
        assertThrows(IllegalStateException::class.java) {
            SessionMigrationStateStore.complete(ignite, plan.copy(schemaId = "schema-other"), verification())
        }
    }

    @Test
    fun `preparing state blocks readiness even after legacy caches are empty`() = withIgnite { ignite ->
        val plan = plan("migration-guard")
        SessionMigrationStateStore.begin(ignite, plan)

        val failure = assertThrows(IllegalStateException::class.java) {
            LegacySessionMigrationGuard.requireReady(ignite)
        }
        assertTrue(failure.message!!.contains("PREPARING"))

        SessionMigrationStateStore.complete(ignite, plan, verification())
        LegacySessionMigrationGuard.requireReady(ignite)
    }

    @Test
    fun `read does not create migration cache`() = withIgnite { ignite ->
        assertNull(ignite.cache<Any, Any>(SessionMigrationStateStore.CACHE_NAME))
        assertNull(SessionMigrationStateStore.read(ignite, "missing"))
        assertNull(ignite.cache<Any, Any>(SessionMigrationStateStore.CACHE_NAME))
    }

    @Test
    fun `preparing and complete state survive a node restart`() {
        val plan = plan("migration-restart")
        val logger = testLogger()
        Ignition.start(configuration(logger)).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            assertEquals(SessionMigrationPhase.PREPARING, SessionMigrationStateStore.begin(ignite, plan).phase)
        }
        Ignition.start(configuration(logger)).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            assertEquals(SessionMigrationPhase.PREPARING,
                SessionMigrationStateStore.read(ignite, plan.migrationId)?.phase)
            SessionMigrationStateStore.complete(ignite, plan, verification())
        }
        Ignition.start(configuration(logger)).use { ignite ->
            ignite.cluster().state(ClusterState.ACTIVE)
            assertEquals(SessionMigrationPhase.COMPLETE,
                SessionMigrationStateStore.read(ignite, plan.migrationId)?.phase)
            LegacySessionMigrationGuard.requireReady(ignite)
        }
    }

    @Test
    fun `nonpersistent default region is rejected before creating metadata cache`() = withIgnite(persistence = false) { ignite ->
        val failure = assertThrows(IllegalStateException::class.java) {
            SessionMigrationStateStore.begin(ignite, plan("migration-memory"))
        }
        assertTrue(failure.message!!.contains("persist", ignoreCase = true))
        assertNull(ignite.cache<Any, Any>(SessionMigrationStateStore.CACHE_NAME))
    }

    @ParameterizedTest
    @EnumSource(value = WALMode::class, names = ["NONE", "BACKGROUND"])
    fun `unsafe server WAL mode is rejected before creating metadata cache`(walMode: WALMode) =
        withIgnite(walMode = walMode) { ignite ->
            val failure = assertThrows(IllegalStateException::class.java) {
                SessionMigrationStateStore.begin(ignite, plan("migration-unsafe-wal"))
            }

            assertTrue(failure.message.orEmpty().contains("WAL"), failure.message)
            assertNull(ignite.cache<Any, Any>(SessionMigrationStateStore.CACHE_NAME))
        }

    @ParameterizedTest
    @EnumSource(value = WALMode::class, names = ["LOG_ONLY", "FSYNC"])
    fun `process durable server WAL modes admit migration state`(walMode: WALMode) =
        withIgnite(walMode = walMode) { ignite ->
            val plan = plan("migration-durable-wal")

            assertEquals(SessionMigrationPhase.PREPARING, SessionMigrationStateStore.begin(ignite, plan).phase)
            assertEquals(SessionMigrationPhase.COMPLETE,
                SessionMigrationStateStore.complete(ignite, plan, verification()).phase)
            assertTrue(ignite.cluster().isWalEnabled(SessionMigrationStateStore.CACHE_NAME))
            LegacySessionMigrationGuard.requireReady(ignite)
        }

    @Test
    fun `reported disabled control cache WAL rejects begin complete and readiness`() = withIgnite { ignite ->
        val plan = plan("migration-cache-wal")
        SessionMigrationStateStore.begin(ignite, plan)
        SessionMigrationStateStore.complete(ignite, plan, verification())
        val actualCluster = ignite.cluster()
        val disabledWalCluster = object : IgniteCluster by actualCluster {
            override fun isWalEnabled(cacheName: String): Boolean =
                if (cacheName == SessionMigrationStateStore.CACHE_NAME) false
                else actualCluster.isWalEnabled(cacheName)
        }
        val reportedDisabled = object : Ignite by ignite {
            override fun cluster(): IgniteCluster = disabledWalCluster
        }
        assertTrue(actualCluster.isWalEnabled(SessionMigrationStateStore.CACHE_NAME))
        assertFalse(reportedDisabled.cluster().isWalEnabled(SessionMigrationStateStore.CACHE_NAME))

        assertWalDisabledAdmission(reportedDisabled, plan)
    }

    @Test
    fun `native disabled control cache WAL rejects begin complete and readiness`() = withIgnite { ignite ->
        val plan = plan("migration-native-cache-wal")
        SessionMigrationStateStore.begin(ignite, plan)
        SessionMigrationStateStore.complete(ignite, plan, verification())

        assertTrue(ignite.cluster().disableWal(SessionMigrationStateStore.CACHE_NAME),
            "The native API must report a WAL state transition")
        val deadline = System.nanoTime() + TimeUnit.SECONDS.toNanos(5)
        while (ignite.cluster().isWalEnabled(SessionMigrationStateStore.CACHE_NAME) && System.nanoTime() < deadline) {
            Thread.sleep(10)
        }
        assertFalse(ignite.cluster().isWalEnabled(SessionMigrationStateStore.CACHE_NAME),
            "The native disabled WAL state must be visible before testing migration admission")

        assertWalDisabledAdmission(ignite, plan)
    }

    private fun assertWalDisabledAdmission(ignite: Ignite, plan: SessionMigrationPlan) {
        listOf<() -> Unit>(
            { SessionMigrationStateStore.begin(ignite, plan) },
            { SessionMigrationStateStore.complete(ignite, plan, verification()) },
            { LegacySessionMigrationGuard.requireReady(ignite) }
        ).forEach { operation ->
            val failure = assertThrows(IllegalStateException::class.java) { operation() }
            assertTrue(failure.message.orEmpty().contains("WAL"), failure.message)
        }
        assertEquals(SessionMigrationPhase.COMPLETE, SessionMigrationStateStore.read(ignite, plan.migrationId)?.phase)
    }

    @Test
    fun `maintenance client uses persistent server evidence for migration state`() {
        val logger = testLogger()
        Ignition.start(configuration(logger, persistence = true)).use { server ->
            server.cluster().state(ClusterState.ACTIVE)
            val discovery = server.configuration().discoverySpi as TcpDiscoverySpi
            val seeds = discovery.ipFinder.registeredAddresses
                .map { "${it.address.hostAddress}:${it.port}" }
            val clientConfig = configuration(logger, persistence = false).apply {
                setIgniteInstanceName("migration-state-client-${UUID.randomUUID()}")
                setConsistentId("migration-state-maintenance-client")
                isClientMode = true
                setWorkDirectory(workDir.resolve("client").toString())
                setDiscoverySpi(TcpDiscoverySpi().apply {
                    setLocalAddress("127.0.0.1")
                    setIpFinder(TcpDiscoveryVmIpFinder(true).setAddresses(seeds))
                    setClientReconnectDisabled(true)
                })
            }
            Ignition.start(clientConfig).use { client ->
                assertTrue(client.cluster().localNode().isClient)
                assertTrue(client.configuration().dataStorageConfiguration
                    .defaultDataRegionConfiguration.isPersistenceEnabled.not())
                assertEquals(SessionMigrationPhase.PREPARING,
                    SessionMigrationStateStore.begin(client, plan("migration-maintenance-client")).phase)
            }
        }
    }

    @Test
    fun `wrong existing cache metadata is rejected`() = withIgnite { ignite ->
        ignite.createCache(CacheConfiguration<String, String>(SessionMigrationStateStore.CACHE_NAME).apply {
            setTypes(String::class.java, String::class.java)
            setCacheMode(CacheMode.PARTITIONED)
            setAtomicityMode(CacheAtomicityMode.ATOMIC)
            setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC)
        })
        assertThrows(IllegalArgumentException::class.java) {
            SessionMigrationStateStore.begin(ignite, plan("migration-wrong-cache"))
        }
    }

    @Test
    fun `readiness rejects an empty incompatible migration cache`() = withIgnite { ignite ->
        ignite.createCache(CacheConfiguration<String, String>(SessionMigrationStateStore.CACHE_NAME).apply {
            setTypes(String::class.java, String::class.java)
            setCacheMode(CacheMode.PARTITIONED)
            setAtomicityMode(CacheAtomicityMode.ATOMIC)
            setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_SYNC)
        })

        assertThrows(IllegalArgumentException::class.java) {
            LegacySessionMigrationGuard.requireReady(ignite)
        }
    }

    @Test
    fun `tampered record and mismatched key fail readiness`() = withIgnite { ignite ->
        val plan = plan("migration-tampered")
        SessionMigrationStateStore.begin(ignite, plan)
        val cache = ignite.cache<String, SessionMigrationRecord>(SessionMigrationStateStore.CACHE_NAME)
        // Remove the valid PREPARING record so the scan must validate the
        // deliberately mismatched key/value pair below.
        cache.remove(plan.migrationId)
        cache.put("wrong-key", SessionMigrationRecord(
            migrationId = plan.migrationId,
            phase = SessionMigrationPhase.PREPARING,
            archiveSha256 = plan.archiveSha256,
            sourceDigest = plan.sourceDigest,
            schemaId = plan.schemaId,
            policyDigest = plan.policyDigest,
            expectedClientCount = plan.expectedClientCount,
            expectedClientDigest = plan.expectedClientDigest,
            receiptDigest = plan.receiptDigest,
            inventoryDigest = plan.inventoryDigest
        ))
        val failure = assertThrows(IllegalStateException::class.java) {
            LegacySessionMigrationGuard.requireReady(ignite)
        }
        assertTrue(failure.message!!.contains("key", ignoreCase = true) ||
            failure.message!!.contains("invalid", ignoreCase = true))
    }

    private fun plan(id: String) = SessionMigrationPlan(
        migrationId = id,
        archiveSha256 = "a".repeat(64),
        sourceDigest = "b".repeat(64),
        schemaId = "taiyi-legacy-v1",
        policyDigest = "c".repeat(64),
        expectedClientCount = 2,
        expectedClientDigest = "d".repeat(64),
        receiptDigest = "e".repeat(64),
        inventoryDigest = "f".repeat(64)
    )

    private fun verification(
        verified: Boolean = true,
        receiptDigest: String = "e".repeat(64),
        inventoryDigest: String = "f".repeat(64),
        clientCount: Long = 2,
        clientDigest: String = "d".repeat(64)
    ) = SessionMigrationVerification(verified, clientCount, clientDigest, receiptDigest, inventoryDigest)

    private fun withIgnite(
        persistence: Boolean = true,
        walMode: WALMode = WALMode.LOG_ONLY,
        block: (Ignite) -> Unit
    ) {
        val handler = ConsoleHandler().apply { level = Level.WARNING }
        val logger = Logger.getAnonymousLogger().apply {
            level = Level.WARNING
            useParentHandlers = false
            addHandler(handler)
        }
        val igniteLogger = object : JavaLogger(logger, false) {
            override fun getLogger(category: Any?): IgniteLogger = this
        }
        try {
            Ignition.start(configuration(igniteLogger, persistence, walMode)).use { ignite ->
                if (persistence) ignite.cluster().state(ClusterState.ACTIVE)
                block(ignite)
            }
        } finally {
            logger.removeHandler(handler)
            handler.close()
        }
    }

    private fun testLogger(): IgniteLogger = object : JavaLogger(Logger.getAnonymousLogger(), false) {
        override fun getLogger(category: Any?): IgniteLogger = this
    }

    private fun configuration(
        logger: IgniteLogger,
        persistence: Boolean = true,
        walMode: WALMode = WALMode.LOG_ONLY
    ) = IgniteConfiguration().apply {
        setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
        setIgniteInstanceName("migration-state-${UUID.randomUUID()}")
        setConsistentId("migration-state-test")
        setGridLogger(logger)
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
            setWalMode(walMode)
            setWalSegmentSize(4 * 1024 * 1024)
            setWalSegments(2)
            setDefaultDataRegionConfiguration(DataRegionConfiguration().apply {
                setInitialSize(32L * 1024 * 1024)
                setMaxSize(128L * 1024 * 1024)
                setPersistenceEnabled(persistence)
            })
        })
    }
}
