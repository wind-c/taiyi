package com.wind.taiyi.storage.ignite

import com.wind.taiyi.config.CacheConfigurations
import com.wind.taiyi.config.EvictionPolicyConfig
import com.wind.taiyi.config.ExpiryPolicyConfig
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.SessionConnectRequest
import com.wind.taiyi.storage.SubscriptionRecord
import com.wind.taiyi.support.collectRetainedPages
import io.netty.handler.codec.mqtt.MqttProperties
import io.netty.handler.codec.mqtt.MqttQoS
import io.vertx.core.buffer.Buffer
import io.vertx.core.json.JsonObject
import io.vertx.mqtt.messages.MqttPublishMessage
import org.apache.ignite.Ignite
import org.apache.ignite.Ignition
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheInterceptorAdapter
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.cache.PartitionLossPolicy
import org.apache.ignite.cache.eviction.lru.LruEvictionPolicyFactory
import org.apache.ignite.cache.store.CacheStoreAdapter
import org.apache.ignite.cluster.ClusterState
import org.apache.ignite.configuration.CacheConfiguration
import org.apache.ignite.configuration.DataRegionConfiguration
import org.apache.ignite.configuration.DataStorageConfiguration
import org.apache.ignite.configuration.IgniteConfiguration
import org.apache.ignite.failure.StopNodeFailureHandler
import org.apache.ignite.spi.discovery.tcp.TcpDiscoverySpi
import org.apache.ignite.spi.discovery.tcp.ipfinder.vm.TcpDiscoveryVmIpFinder
import org.junit.jupiter.api.Assertions.assertArrayEquals
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.EnumSource
import org.junit.jupiter.params.provider.ValueSource
import java.io.Serializable
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeUnit
import javax.cache.Cache
import javax.cache.configuration.FactoryBuilder
import javax.cache.expiry.CreatedExpiryPolicy
import javax.cache.expiry.Duration

class IgniteRetainedDurabilityConfigurationTest {
    @TempDir
    lateinit var workDir: Path

    @ParameterizedTest(name = "{0}")
    @EnumSource(UnsafeRetainedConfiguration::class)
    fun `startup rejects unsafe retained durability without changing stored data or creating owned metadata`(
        scenario: UnsafeRetainedConfiguration
    ): Unit = withIgnite { ignite ->
        // Arrange: actual-cache cases begin with real public Owned state. Declared-profile
        // cases have no Owned caches, so the same assertion checks validation order.
        val safe = safeConfigurations()
        val original = if (scenario.name.startsWith("ACTUAL_")) IgniteStorageManager(ignite, safe) else null
        val connected = original?.ownedSessionStorage?.let { owned ->
            owned.activate(owned.beginConnect(SessionConnectRequest(
                "retained-config-owner", "retained-config-test", ignite.cluster().localNode().id(),
                "retained-config-connection", 5, false, 0xFFFFFFFFL
            ))).also { session ->
                owned.subscribe(session.owner, listOf(SubscriptionRecord(
                    id = "retained-config-owner:guard/#", clientId = session.owner.clientId,
                    topicFilter = "guard/#", qos = 1, nodeId = session.owner.nodeId, shardKey = "guard"
                )))
            }
        }
        val ownedBefore = connected?.let { requireNotNull(original).ownedSessionStorage.snapshot(it.owner) }
        val retained = IgniteRetainedMessageStorage(ignite, safe.retainedMessages)
        val topic = "guard/retained/value"
        val payload = "retained-value-before-rejected-startup".toByteArray(Charsets.UTF_8)
        retained.saveRetainedMessage(topic, MqttPublishMessage.create(
            7, MqttQoS.AT_LEAST_ONCE, false, true, topic, Buffer.buffer(payload), MqttProperties()
        ))
        val saved = requireNotNull(retained.cache.get(topic))
        var actual = retained.cache

        if (original != null) {
            // Preserve the real retained entity/table/fields; change only the tested
            // external setting. Creation and reading the seed must succeed before Act.
            @Suppress("UNCHECKED_CAST")
            val configurationClass = CacheConfiguration::class.java as Class<CacheConfiguration<String, RetainedMessageRecord>>
            val replacement = CacheConfiguration(actual.getConfiguration(configurationClass))
            when (scenario) {
                UnsafeRetainedConfiguration.ACTUAL_OLD_PROFILE -> {
                    replacement.setAtomicityMode(CacheAtomicityMode.ATOMIC)
                    replacement.setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_ASYNC)
                }
                UnsafeRetainedConfiguration.ACTUAL_ATOMIC -> replacement.setAtomicityMode(CacheAtomicityMode.ATOMIC)
                UnsafeRetainedConfiguration.ACTUAL_FULL_ASYNC ->
                    replacement.setWriteSynchronizationMode(CacheWriteSynchronizationMode.FULL_ASYNC)
                UnsafeRetainedConfiguration.ACTUAL_TTL -> replacement.setExpiryPolicyFactory(
                    CreatedExpiryPolicy.factoryOf(Duration(TimeUnit.DAYS, 1))
                )
                UnsafeRetainedConfiguration.ACTUAL_EVICTION -> {
                    replacement.setOnheapCacheEnabled(true)
                    replacement.setEvictionPolicyFactory(LruEvictionPolicyFactory<String, RetainedMessageRecord>(1_000))
                }
                UnsafeRetainedConfiguration.ACTUAL_STORE ->
                    replacement.setCacheStoreFactory(FactoryBuilder.factoryOf(EmptyRetainedGuardStore()))
                UnsafeRetainedConfiguration.ACTUAL_READ_THROUGH -> {
                    replacement.setCacheStoreFactory(FactoryBuilder.factoryOf(EmptyRetainedGuardStore()))
                    replacement.setReadThrough(true)
                }
                UnsafeRetainedConfiguration.ACTUAL_WRITE_THROUGH -> {
                    replacement.setCacheStoreFactory(FactoryBuilder.factoryOf(EmptyRetainedGuardStore()))
                    replacement.setWriteThrough(true)
                }
                UnsafeRetainedConfiguration.ACTUAL_WRITE_BEHIND -> {
                    replacement.setCacheStoreFactory(FactoryBuilder.factoryOf(EmptyRetainedGuardStore()))
                    replacement.setWriteThrough(true)
                    replacement.setWriteBehindEnabled(true)
                }
                UnsafeRetainedConfiguration.ACTUAL_INTERCEPTOR -> replacement.setInterceptor(RetainedGuardInterceptor())
                UnsafeRetainedConfiguration.ACTUAL_NONDEFAULT_REGION -> replacement.setDataRegionName("non-session-region")
                UnsafeRetainedConfiguration.ACTUAL_SQL_SCHEMA -> replacement.setSqlSchema("RETAINED_GUARD_WRONG_SCHEMA")
                UnsafeRetainedConfiguration.ACTUAL_IGNORE_PARTITION_LOSS ->
                    replacement.setPartitionLossPolicy(PartitionLossPolicy.IGNORE)
                else -> error("Declared cases must not replace an actual cache")
            }
            ignite.destroyCache(CacheName.RETAINED_MESSAGES)
            actual = ignite.createCache(replacement)
            actual.put(topic, saved)
        }
        assertArrayEquals(payload, requireNotNull(actual.get(topic)).payload,
            "Unsafe fixtures must still contain the seed before testing startup")
        val names = ignite.cacheNames().toSet()
        val declared = when (scenario) {
            UnsafeRetainedConfiguration.DECLARED_ATOMIC -> safe.retainedMessages.copy(atomicityMode = "ATOMIC")
            UnsafeRetainedConfiguration.DECLARED_FULL_ASYNC -> safe.retainedMessages.copy(writeSynchronizationMode = "FULL_ASYNC")
            UnsafeRetainedConfiguration.DECLARED_TTL -> safe.retainedMessages.copy(expiryPolicy = ExpiryPolicyConfig("CREATED", 86_400_000))
            UnsafeRetainedConfiguration.DECLARED_EVICTION -> safe.retainedMessages.copy(evictionPolicy = EvictionPolicyConfig("LRU", 1_000))
            else -> safe.retainedMessages
        }

        // Act: the public manager must diagnose this retained contract before it
        // creates or mutates Owned caches, not fail later on an unrelated entity.
        val failure = assertThrows(IllegalArgumentException::class.java) {
            IgniteStorageManager(ignite, safe.copy(retainedMessages = declared))
        }

        // Assert: rejection is specific, read-only, and leaves the original owner usable.
        assertTrue(failure.message.orEmpty().contains(CacheName.RETAINED_MESSAGES), failure.message)
        assertTrue(failure.message.orEmpty().contains(scenario.reason, ignoreCase = true), failure.message)
        assertEquals(names, ignite.cacheNames().toSet(), "Rejected startup must not create Owned metadata caches")
        val unchanged = requireNotNull(actual.get(topic))
        assertArrayEquals(payload, unchanged.payload)
        assertEquals(saved.timestamp, unchanged.timestamp)
        assertEquals(saved.propertiesJson, unchanged.propertiesJson)
        if (connected != null) {
            assertEquals(ownedBefore, requireNotNull(original).ownedSessionStorage.snapshot(connected.owner))
        }
    }

    @ParameterizedTest(name = "explicitDefaultRegion={0}")
    @ValueSource(booleans = [false, true])
    fun `transactional full sync retained storage reopens with implicit or explicit default region`(
        explicitDefaultRegion: Boolean
    ): Unit = withIgnite { ignite ->
        val config = safeConfigurations()
        val first = IgniteStorageManager(ignite, config)
        val connected = first.ownedSessionStorage.activate(first.ownedSessionStorage.beginConnect(SessionConnectRequest(
            "retained-config-control", "retained-config-test", ignite.cluster().localNode().id(),
            "retained-config-control-connection", 5, false, 0xFFFFFFFFL
        )))
        val ownedBefore = first.ownedSessionStorage.snapshot(connected.owner)
        val topic = "guard/retained/control"
        val message = MqttPublishMessage.create(8, MqttQoS.AT_LEAST_ONCE, false, true,
            topic, Buffer.buffer("valid-retained-control"), MqttProperties())
        first.retainedMessageStorage.saveRetainedMessage(topic, message)
        if (explicitDefaultRegion) {
            val existing = requireNotNull(ignite.cache<String, RetainedMessageRecord>(CacheName.RETAINED_MESSAGES))
            @Suppress("UNCHECKED_CAST")
            val configurationClass = CacheConfiguration::class.java as Class<CacheConfiguration<String, RetainedMessageRecord>>
            val saved = requireNotNull(existing.get(topic))
            val replacement = CacheConfiguration(existing.getConfiguration(configurationClass)).setDataRegionName(
                ignite.configuration().dataStorageConfiguration.defaultDataRegionConfiguration.name
            )
            ignite.destroyCache(CacheName.RETAINED_MESSAGES)
            ignite.createCache(replacement).put(topic, saved)
        }
        val names = ignite.cacheNames().toSet()

        val reopened = IgniteStorageManager(ignite, config)

        assertEquals(names, ignite.cacheNames().toSet())
        assertEquals(ownedBefore, reopened.ownedSessionStorage.snapshot(connected.owner))
        assertEquals("valid-retained-control", requireNotNull(reopened.retainedMessageStorage
            .getRetainedMessage(topic)).message.payload().toString(Charsets.UTF_8))
        assertEquals(setOf(topic), reopened.retainedMessageStorage.collectRetainedPages("guard/retained/#").keys)
    }

    private fun safeConfigurations(): CacheConfigurations {
        val json = JsonObject()
        listOf("clients", "sessions", "retainedMessages", "subscriptions", "inflightMessages",
            "loginAuth", "publishAcl", "subscribeAcl", "rules", "actionConfigs", "connectorConfigs").forEach { name ->
            json.put(name, JsonObject().put("backups", 0))
        }
        json.put("ownedSessions", JsonObject().apply {
            listOf("headers", "subscriptions", "inflight", "cleanup", "publications", "receipts").forEach { name ->
                put(name, JsonObject().put("backups", 0))
            }
        })
        return CacheConfigurations.fromJson(json)
    }

    // Same bounded native lifecycle as IgniteOwnedSessionStorageTest, including its
    // real second region so the nondefault-region fixture is valid in Ignite itself.
    private fun withIgnite(block: (Ignite) -> Unit) {
        val configuration = IgniteConfiguration().apply {
            setUserAttributes(mapOf(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE to LegacySessionMigrationGuard.SCHEMA_VERSION))
            setIgniteInstanceName("retained-durability-${UUID.randomUUID()}")
            setConsistentId("retained-config-test")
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
                setDataRegionConfigurations(DataRegionConfiguration().apply {
                    setName("non-session-region")
                    setInitialSize(16L * 1024 * 1024)
                    setMaxSize(64L * 1024 * 1024)
                    setPersistenceEnabled(false)
                })
            })
        }
        Ignition.start(configuration).use(block)
    }

    enum class UnsafeRetainedConfiguration(val reason: String) {
        DECLARED_ATOMIC("transaction"),
        DECLARED_FULL_ASYNC("sync"),
        DECLARED_TTL("expir"),
        DECLARED_EVICTION("evict"),
        ACTUAL_OLD_PROFILE("transaction"),
        ACTUAL_ATOMIC("transaction"),
        ACTUAL_FULL_ASYNC("sync"),
        ACTUAL_TTL("expir"),
        ACTUAL_EVICTION("evict"),
        ACTUAL_STORE("store"),
        ACTUAL_READ_THROUGH("store"),
        ACTUAL_WRITE_THROUGH("store"),
        ACTUAL_WRITE_BEHIND("store"),
        ACTUAL_INTERCEPTOR("interceptor"),
        ACTUAL_NONDEFAULT_REGION("region"),
        ACTUAL_SQL_SCHEMA("schema"),
        ACTUAL_IGNORE_PARTITION_LOSS("partition")
    }
}

private class EmptyRetainedGuardStore : CacheStoreAdapter<String, RetainedMessageRecord>(), Serializable {
    override fun load(key: String): RetainedMessageRecord? = null
    override fun write(entry: Cache.Entry<out String, out RetainedMessageRecord>): Unit = Unit
    override fun delete(key: Any): Unit = Unit
}

private class RetainedGuardInterceptor : CacheInterceptorAdapter<String, RetainedMessageRecord>()
