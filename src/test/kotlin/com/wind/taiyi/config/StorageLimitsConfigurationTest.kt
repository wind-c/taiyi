package com.wind.taiyi.config

import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertThrows
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.math.BigInteger

class StorageLimitsConfigurationTest {
    @Test
    fun `storage limits default to bounded finite values`() {
        val limits = TaiyiConfig.fromJson(JsonObject()).storageLimits
        assertEquals(100_000L, limits.retainedMessagesMaxEntries)
        assertEquals(268_435_456L, limits.retainedMessagesMaxBytes)
        assertEquals(100_000L, limits.publishAclMaxEntries)
        assertEquals(100_000L, limits.subscribeAclMaxEntries)
        assertEquals(10_000L, limits.rulesMaxEntries)
        assertEquals(10_000L, limits.actionConfigsMaxEntries)
        assertEquals(10_000L, limits.connectorConfigsMaxEntries)
    }

    @Test
    fun `storage limits preserve explicit integral values`() {
        val json = JsonObject().put("storageLimits", JsonObject()
            .put("retainedMessages", JsonObject().put("maxEntries", 1L).put("maxBytes", Long.MAX_VALUE))
            .put("publishAcl", JsonObject().put("maxEntries", 2))
            .put("subscribeAcl", JsonObject().put("maxEntries", 3))
            .put("rules", JsonObject().put("maxEntries", 4))
            .put("actionConfigs", JsonObject().put("maxEntries", 5))
            .put("connectorConfigs", JsonObject().put("maxEntries", 6)))

        val limits = TaiyiConfig.fromJson(json).storageLimits
        assertEquals(1L, limits.retainedMessagesMaxEntries)
        assertEquals(Long.MAX_VALUE, limits.retainedMessagesMaxBytes)
        assertEquals(2L, limits.publishAclMaxEntries)
        assertEquals(3L, limits.subscribeAclMaxEntries)
        assertEquals(4L, limits.rulesMaxEntries)
        assertEquals(5L, limits.actionConfigsMaxEntries)
        assertEquals(6L, limits.connectorConfigsMaxEntries)
    }

    @ParameterizedTest
    @CsvSource(
        "retainedMessages,maxEntries", "retainedMessages,maxBytes", "publishAcl,maxEntries",
        "subscribeAcl,maxEntries", "rules,maxEntries", "actionConfigs,maxEntries", "connectorConfigs,maxEntries"
    )
    fun `validation rejects nonpositive storage limits with their exact field`(group: String, field: String) {
        for (value in listOf(0L, -1L)) {
            val json = JsonObject().put("storageLimits", JsonObject().put(group, JsonObject().put(field, value)))
            val errors = ConfigValidator().validate(TaiyiConfig.fromJson(json)).errors
            assertTrue(errors.any { it.contains("storageLimits.$group.$field") }, "Got: $errors")
        }
    }

    @ParameterizedTest
    @CsvSource(
        "retainedMessages,maxEntries", "retainedMessages,maxBytes", "publishAcl,maxEntries",
        "subscribeAcl,maxEntries", "rules,maxEntries", "actionConfigs,maxEntries", "connectorConfigs,maxEntries"
    )
    fun `parsing rejects nonintegral or out of range storage limits at their exact field`(group: String, field: String) {
        val invalid = listOf<Any>("1", true, 1.5, BigInteger.valueOf(Long.MAX_VALUE).add(BigInteger.ONE))
        for (value in invalid) {
            val json = JsonObject().put("storageLimits", JsonObject().put(group, JsonObject().put(field, value)))
            val failure = assertThrows(IllegalArgumentException::class.java) {
                TaiyiConfig.fromJson(json)
            }
            assertTrue(failure.message.orEmpty().contains("storageLimits.$group.$field"), failure.message)
        }
    }

    @ParameterizedTest
    @ValueSource(strings = ["name", "atomicityMode", "writeSynchronizationMode", "cacheMode", "backups", "expiryPolicy", "evictionPolicy"])
    fun `quota-controlled config caches reject unsafe settings at the configured field`(setting: String) {
        val invalidValue: Any = when (setting) {
            "name" -> "CUSTOM_CACHE"
            "atomicityMode" -> "ATOMIC"
            "writeSynchronizationMode" -> "PRIMARY_SYNC"
            "cacheMode" -> "LOCAL"
            "backups" -> -1
            "expiryPolicy" -> JsonObject().put("type", "CREATED").put("duration", 1)
            "evictionPolicy" -> JsonObject().put("type", "LRU").put("maxSize", 1)
            else -> error("Unknown setting")
        }
        for (clustered in listOf(false, true)) {
            val profile = if (clustered) "igniteCluster" else "igniteStandalone"
            for (cache in listOf("publishAcl", "subscribeAcl", "rules", "actionConfigs", "connectorConfigs")) {
                val json = validConfig(clustered).put(profile, JsonObject().put("cacheConfiguration",
                    JsonObject().put(cache, JsonObject().put(setting, invalidValue))))
                val errors = ConfigValidator().validate(TaiyiConfig.fromJson(json)).errors
                assertTrue(errors.any { it.contains("$profile.cacheConfiguration.$cache") },
                    "Invalid $cache $setting must identify its field: $errors")
            }
        }
    }

    @Test
    fun `quota-controlled config caches must share cache mode and backups`() {
        val json = validConfig(true).put("igniteCluster", JsonObject().put("cacheConfiguration",
            JsonObject().put("connectorConfigs", JsonObject()
                .put("cacheMode", "REPLICATED").put("backups", 2))))
        val errors = ConfigValidator().validate(TaiyiConfig.fromJson(json)).errors
        assertTrue(errors.any { it.contains("igniteCluster.cacheConfiguration.connectorConfigs.cacheMode") }, "$errors")
        assertTrue(errors.any { it.contains("igniteCluster.cacheConfiguration.connectorConfigs.backups") }, "$errors")
    }

    @ParameterizedTest
    @ValueSource(strings = ["config", "src/main/resources/config", "docker/node1/config", "docker/node2/config", "docker/node3/config"])
    fun `external packaged and Docker configs ship matching transactional quota cache settings`(directory: String) = runBlocking {
        val vertx = Vertx.vertx()
        try {
            val config = ConfigLoader.loadConfig(vertx, directory)
            assertEquals(100_000L, config.storageLimits.retainedMessagesMaxEntries)
            assertEquals(268_435_456L, config.storageLimits.retainedMessagesMaxBytes)
            for (profile in listOf(config.igniteStandalone, config.igniteCluster)) {
                val caches = profile.cacheConfiguration
                val controlled = listOf(caches.publishAcl, caches.subscribeAcl, caches.rules,
                    caches.actionConfigs, caches.connectorConfigs)
                assertTrue(controlled.all { it.atomicityMode == "TRANSACTIONAL" })
                assertTrue(controlled.all { it.writeSynchronizationMode == "FULL_SYNC" })
                assertTrue(controlled.all { it.expiryPolicy == null && it.evictionPolicy == null })
                assertTrue(controlled.all { it.cacheMode == controlled.first().cacheMode && it.backups == controlled.first().backups })
                assertTrue(ConfigValidator().validate(config).isValid)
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
