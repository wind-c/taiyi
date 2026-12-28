package com.wind.taiyi.ignite

import com.wind.taiyi.Application
import com.wind.taiyi.config.IgniteConfig
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import io.vertx.core.json.JsonObject
import org.apache.ignite.cache.CacheAtomicityMode
import org.apache.ignite.cache.CacheMode
import org.apache.ignite.cache.CacheWriteSynchronizationMode
import org.apache.ignite.configuration.CacheConfiguration
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertNotNull
import org.junit.jupiter.api.Assertions.assertNull
import org.junit.jupiter.api.Test

class IgniteConfiguratorTest {

    @Test
    fun `typed configuration should replicate Vertx internal caches`() {
        Application.nodeId = "ignite-configurator-test"
        val config = IgniteConfigurator.createConfiguration(IgniteConfig.fromJson(baseIgniteJson()))

        assertReplicatedVertxInternalCaches(config.cacheConfiguration)
        assertEquals(false, config.binaryConfiguration?.isCompactFooter,
            "Custom Ignite instances must preserve the Vert.x cluster manager's non-compact footer requirement")
    }

    @Test
    fun `json configuration should replicate Vertx internal caches`() {
        Application.nodeId = "ignite-configurator-test"
        val config = IgniteConfigurator.createConfiguration(baseIgniteJson())

        assertReplicatedVertxInternalCaches(config.cacheConfiguration)
        assertEquals(false, config.binaryConfiguration?.isCompactFooter,
            "Custom Ignite instances must preserve the Vert.x cluster manager's non-compact footer requirement")
    }

    @Test
    fun `configuration disables the unused Ignite REST connector to preserve the broker API port`() {
        val previousNodeId = try {
            Application.nodeId
        } catch (_: UninitializedPropertyAccessException) {
            null
        }
        Application.nodeId = "ignite-configurator-rest-test"
        try {
            val typed = IgniteConfigurator.createConfiguration(IgniteConfig.fromJson(baseIgniteJson()))
            val json = IgniteConfigurator.createConfiguration(baseIgniteJson())

            assertAll("Taiyi owns its API listener and does not configure an Ignite REST service",
                { assertNull(typed.connectorConfiguration,
                    "Typed configuration must disable the implicit Ignite REST connector and its API port collision") },
                { assertNull(json.connectorConfiguration,
                    "JSON configuration must disable the implicit Ignite REST connector and its API port collision") })
        } finally {
            previousNodeId?.let { Application.nodeId = it }
        }
    }

    private fun assertReplicatedVertxInternalCaches(caches: Array<CacheConfiguration<*, *>>) {
        val byName = caches.associateBy { it.name }

        listOf("__vertx.nodeInfo", "__vertx.subs").forEach { cacheName ->
            val cache = byName[cacheName]
            assertNotNull(cache, "Expected $cacheName cache configuration")
            assertEquals(CacheMode.REPLICATED, cache?.cacheMode)
            assertEquals(CacheAtomicityMode.ATOMIC, cache?.atomicityMode)
            assertEquals(CacheWriteSynchronizationMode.FULL_SYNC, cache?.writeSynchronizationMode)
        }
    }

    private fun baseIgniteJson(): JsonObject {
        return JsonObject()
            .put("instanceName", "ignite-configurator-test")
            .put("dataStorageConfiguration", JsonObject()
                .put("defaultDataRegionConfiguration", JsonObject()
                    .put("name", "default")
                    .put("initialSize", 64L * 1024L * 1024L)
                    .put("maxSize", 128L * 1024L * 1024L)
                    .put("persistenceEnabled", false)
                    .put("metricsEnabled", false)))
    }
}
