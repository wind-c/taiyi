package com.wind.taiyi.config

import com.wind.taiyi.Application
import com.wind.taiyi.storage.CacheName
import com.wind.taiyi.storage.ignite.IgniteConfigurator
import com.wind.taiyi.storage.ignite.LegacySessionMigrationGuard
import io.vertx.core.json.JsonObject
import io.vertx.core.Vertx
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource

class OwnedSessionConfigurationTest {
    @Test
    fun `outbound byte admission has a finite default and preserves exact integral limits`() {
        assertEquals(16_777_216L, CacheConfigurations.fromJson(JsonObject()).ownedSessions.maxOutboundBytesPerSession)
        for (limit in listOf(1L, 2048L, Long.MAX_VALUE)) {
            val caches = CacheConfigurations.fromJson(JsonObject().put("ownedSessions", JsonObject()
                .put("maxOutboundBytesPerSession", limit)))
            assertEquals(limit, caches.ownedSessions.maxOutboundBytesPerSession)
        }
    }

    @Test
    fun `outbound byte admission rejects nonpositive and nonintegral limits at the configured field`() {
        for (clustered in listOf(false, true)) {
            val profile = if (clustered) "igniteCluster" else "igniteStandalone"
            fun configured(value: Any?) = validConfig(clustered).put(profile, JsonObject()
                .put("cacheConfiguration", JsonObject().put("ownedSessions", JsonObject()
                    .put("maxOutboundBytesPerSession", value))))
            for (value in listOf(0L, -1L)) {
                val validation = ConfigValidator().validate(TaiyiConfig.fromJson(configured(value)))
                assertTrue(validation.errors.any {
                    it.contains("$profile.cacheConfiguration.ownedSessions.maxOutboundBytesPerSession")
                }, validation.errors.toString())
            }
            for (value in listOf<Any?>(null, "2048", true, 1.5,
                java.math.BigInteger.valueOf(Long.MAX_VALUE).add(java.math.BigInteger.ONE))) {
                val failure = assertThrows(IllegalArgumentException::class.java) {
                    TaiyiConfig.fromJson(configured(value))
                }
                assertTrue(failure.message.orEmpty().contains("ownedSessions.maxOutboundBytesPerSession"))
            }
        }
    }

    @ParameterizedTest(name = "{0}.{1}")
    @CsvSource("publications, backups", "publications, cacheMode", "receipts, backups", "receipts, cacheMode", "inflight, backups", "inflight, cacheMode")
    fun `publication receipt and outbound durability settings must match the selected profile header`(cache: String, setting: String) {
        val invalidValue: Any = if (setting == "backups") 0 else "REPLICATED"
        for (clustered in listOf(false, true)) {
            val profile = if (clustered) "igniteCluster" else "igniteStandalone"
            val json = validConfig(clustered).put(profile, JsonObject().put("cacheConfiguration", JsonObject()
                .put("ownedSessions", JsonObject().put(cache, JsonObject().put(setting, invalidValue)))))

            val result = ConfigValidator().validate(TaiyiConfig.fromJson(json))

            assertTrue(result.errors.any { it.contains("$profile.cacheConfiguration.ownedSessions.$cache.$setting") },
                "The mismatched durability setting must identify its configured field: ${result.errors}")
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["SESSION_WILLS_V2", "custom-old-wills"])
    fun `obsolete owned will cache settings fail instead of being silently ignored`(cacheName: String) {
        val failure = assertThrows(IllegalArgumentException::class.java) {
            CacheConfigurations.fromJson(JsonObject().put("ownedSessions", JsonObject()
                .put("wills", JsonObject().put("name", cacheName).put("backups", 0))))
        }
        assertTrue(failure.message.orEmpty().contains("ownedSessions.wills"))
    }

    @ParameterizedTest
    @ValueSource(strings = ["maxPendingPublications", "maxPendingBytes", "maxReceiptSlots", "maxCompletedWillMarkers", "maxDeliveryPlanBytes", "maxDeliveryTargetSlots"])
    fun `publication capacity rejects nonpositive and nonintegral limits at their exact field`(field: String) {
        for (clustered in listOf(false, true)) {
            val profile = if (clustered) "igniteCluster" else "igniteStandalone"
            fun configured(value: Any) = validConfig(clustered).put(profile, JsonObject()
                .put("cacheConfiguration", JsonObject().put("ownedSessions", JsonObject()
                    .put("publicationCapacity", JsonObject().put(field, value)))))
            for (value in listOf(0L, -1L)) {
                val validation = ConfigValidator().validate(TaiyiConfig.fromJson(configured(value)))
                assertTrue(validation.errors.any { it.contains("$profile.cacheConfiguration.ownedSessions.publicationCapacity.$field") },
                    "Invalid $field=$value must identify its configured field: ${validation.errors}")
            }
            for (value in listOf<Any>(1.5, java.math.BigInteger.valueOf(Long.MAX_VALUE).add(java.math.BigInteger.ONE))) {
                val failure = assertThrows(IllegalArgumentException::class.java) { TaiyiConfig.fromJson(configured(value)) }
                assertTrue(failure.message.orEmpty().contains("publicationCapacity.$field"))
            }
        }
    }

    @Test
    fun `both Ignite configuration entry points advertise the owned session schema`() {
        val previousNode = runCatching { Application.nodeId }.getOrNull()
        Application.nodeId = "owned-session-configuration-test"
        try {
            val json = JsonObject().put("instanceName", "owned-session-configuration-test")
            val typed = IgniteConfigurator.createConfiguration(IgniteConfig.fromJson(json))
            val raw = IgniteConfigurator.createConfiguration(json)

            for (configuration in listOf(typed, raw)) {
                assertEquals(LegacySessionMigrationGuard.SCHEMA_VERSION,
                    configuration.userAttributes?.get(LegacySessionMigrationGuard.SCHEMA_ATTRIBUTE))
            }
        } finally {
            previousNode?.let { Application.nodeId = it }
        }
    }

    @Test
    fun `cache configuration reads the explicit owned session namespace`() {
        val caches = CacheConfigurations.fromJson(JsonObject().put("ownedSessions", JsonObject()
            .put("headers", JsonObject().put("backups", 0).put("statisticsEnabled", true))))

        assertEquals(0, caches.ownedSessions.headers.backups)
        assertTrue(caches.ownedSessions.headers.statisticsEnabled)
        assertEquals(CacheName.SESSION_HEADERS_V2, caches.ownedSessions.headers.name)
        assertEquals(CacheName.SESSION_SUBSCRIPTIONS_V2, caches.ownedSessions.subscriptions.name)
        assertEquals(CacheName.SESSION_INFLIGHT_V2, caches.ownedSessions.inflight.name)
        assertEquals(CacheName.SESSION_CLEANUP_V2, caches.ownedSessions.cleanup.name)
        assertEquals(CacheName.PUBLICATIONS_V1, caches.ownedSessions.publications.name)
        assertEquals(CacheName.INBOUND_QOS2_RECEIPTS_V1, caches.ownedSessions.receipts.name)
    }

    @ParameterizedTest
    @ValueSource(strings = ["name", "atomicityMode", "writeSynchronizationMode", "cacheMode", "backups", "expiryPolicy", "evictionPolicy"])
    fun `unsafe owned cache settings identify the exact field in either selected profile`(setting: String) {
        val invalidValue: Any = when (setting) {
            "name" -> "wrong-cache"
            "atomicityMode" -> "ATOMIC"
            "writeSynchronizationMode" -> "PRIMARY_SYNC"
            "cacheMode" -> "LOCAL"
            "backups" -> -1
            "expiryPolicy" -> JsonObject().put("type", "CREATED").put("duration", 1)
            "evictionPolicy" -> JsonObject().put("type", "LRU").put("maxSize", 1)
            else -> error("Unknown test setting")
        }
        for (clustered in listOf(false, true)) {
            val profile = if (clustered) "igniteCluster" else "igniteStandalone"
            for (cache in listOf("headers", "subscriptions", "inflight", "cleanup", "publications", "receipts")) {
                val json = validConfig(clustered).put(profile, JsonObject().put("cacheConfiguration", JsonObject()
                    .put("ownedSessions", JsonObject().put(cache, JsonObject().put(setting, invalidValue)))))

                val result = ConfigValidator().validate(TaiyiConfig.fromJson(json))

                assertTrue(result.errors.any { it.contains("$profile.cacheConfiguration.ownedSessions.$cache") },
                    "Invalid $setting must identify the owned cache, got: ${result.errors}")
            }
        }
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `valid transactional owned defaults can start in either profile`(clustered: Boolean) {
        val result = ConfigValidator().validate(TaiyiConfig.fromJson(validConfig(clustered)))
        assertTrue(result.isValid, result.errors.toString())
    }

    @ParameterizedTest
    @ValueSource(strings = ["name", "atomicityMode", "writeSynchronizationMode", "cacheMode", "backups", "expiryPolicy", "evictionPolicy"])
    fun `retained configuration rejects unsafe settings at the configured field`(setting: String) {
        val invalidValue: Any = when (setting) {
            "name" -> "CUSTOM_RETAINED"
            "atomicityMode" -> "ATOMIC"
            "writeSynchronizationMode" -> "FULL_ASYNC"
            "cacheMode" -> "LOCAL"
            "backups" -> -1
            "expiryPolicy" -> JsonObject().put("type", "CREATED").put("duration", 1)
            "evictionPolicy" -> JsonObject().put("type", "LRU").put("maxSize", 1)
            else -> error("Unknown retained setting")
        }
        for (clustered in listOf(false, true)) {
            val profile = if (clustered) "igniteCluster" else "igniteStandalone"
            val json = validConfig(clustered).put(profile, JsonObject().put("cacheConfiguration", JsonObject()
                .put("retainedMessages", JsonObject().put(setting, invalidValue))))
            val result = ConfigValidator().validate(TaiyiConfig.fromJson(json))
            assertTrue(result.errors.any { it.contains("$profile.cacheConfiguration.retainedMessages.$setting") },
                "Unsafe retained $setting must identify its configured field: ${result.errors}")
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["config", "src/main/resources/config", "docker/node1/config", "docker/node2/config", "docker/node3/config"])
    fun `external and packaged Ignite profiles support atomic retained publication`(directory: String) = runBlocking {
        val vertx = Vertx.vertx()
        try {
            val config = ConfigLoader.loadConfig(vertx, directory)
            for (profile in listOf(config.igniteStandalone, config.igniteCluster)) {
                val caches = profile.cacheConfiguration
                assertEquals("TRANSACTIONAL", caches.retainedMessages.atomicityMode)
                assertEquals("FULL_SYNC", caches.retainedMessages.writeSynchronizationMode)
                assertEquals(caches.ownedSessions.headers.cacheMode, caches.retainedMessages.cacheMode)
                assertEquals(caches.ownedSessions.headers.backups, caches.retainedMessages.backups)
                assertEquals(null, caches.retainedMessages.expiryPolicy)
                assertEquals(null, caches.retainedMessages.evictionPolicy)
            }
        } finally {
            vertx.close().coAwait()
        }
    }

    private fun validConfig(clustered: Boolean) = JsonObject()
        .put("api", JsonObject().put("port", 8080).put("jwt", JsonObject().put("secret", "a".repeat(32))))
        .put("mqtt", JsonObject().put("tcp", JsonObject().put("port", 1883))
            .put("websocket", JsonObject().put("port", 8883)))
        .put("metrics", JsonObject().put("port", 9090))
        .put("vertx", JsonObject().put("cluster", JsonObject().put("enabled", clustered))
            .put("eventBus", JsonObject().put("port", 5701)))
}
