package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource

class IgniteCacheContractConfigTest {
    @ParameterizedTest // 缺省配置必须为每个存储领域分配独立、固定的物理缓存名。
    @ValueSource(strings = ["igniteCluster", "igniteStandalone"])
    fun `missing cache configuration preserves distinct storage names`(section: String) {
        val config = TaiyiConfig.fromJson(JsonObject())
        val caches = if (section == "igniteCluster") config.igniteCluster.cacheConfiguration
            else config.igniteStandalone.cacheConfiguration

        assertEquals(expectedNames.values.toList(), cacheNames(caches))
    }

    @ParameterizedTest // 每个缓存块省略 name 时保留领域名，并继续应用显式配置的容量等设置。
    @ValueSource(strings = ["igniteCluster", "igniteStandalone"])
    fun `partial cache blocks preserve defaults and explicit settings`(section: String) {
        val json = JsonObject()
        expectedNames.keys.forEach { json.put(it, JsonObject().put("backups", 0)) }
        json.put("ownedSessions", JsonObject()
            .put("headers", JsonObject().put("backups", 0))
            .put("inflight", JsonObject().put("backups", 0)))
        val config = validConfig(section, json)
        val caches = if (section == "igniteCluster") config.igniteCluster.cacheConfiguration
            else config.igniteStandalone.cacheConfiguration

        assertEquals(expectedNames.values.toList(), cacheNames(caches))
        assertEquals(0, caches.sessions.backups)
        assertEquals(0, caches.actionConfigs.backups)
        assertEquals(0, caches.connectorConfigs.backups)
        assertTrue(ConfigValidator().validate(config).isValid)
    }

    @ParameterizedTest // 会话重定向到 ACL 缓存时，实际启用的 Ignite 配置必须在启动前失败。
    @ValueSource(strings = ["igniteCluster", "igniteStandalone"])
    fun `validation rejects a session cache that aliases an ACL cache`(section: String) {
        val config = validConfig(section, JsonObject().put("sessions",
            JsonObject().put("name", "SUBSCRIBE_ACL")))

        val result = ConfigValidator().validate(config)

        assertTrue(result.errors.any { it.contains("$section.cacheConfiguration") && it.contains("SESSIONS") },
            "Expected the active session cache contract to fail, got ${result.errors}")
        assertTrue(result.errors.any { it.contains("unique") && it.contains("SUBSCRIBE_ACL") },
            "Expected duplicate physical cache names to fail, got ${result.errors}")
    }

    @ParameterizedTest // 十一个缓存的显式错误名称都必须被拒绝，不能只校验 Session。
    @MethodSource("invalidCacheNames")
    fun `validation enforces every fixed physical cache name`(section: String, field: String, expected: String) {
        val config = validConfig(section, JsonObject().put(field, JsonObject().put("name", "CUSTOM_CACHE")))

        val errors = ConfigValidator().validate(config).errors

        assertTrue(errors.any { it.contains("$section.cacheConfiguration") && it.contains(expected) },
            "Expected the $field cache contract to fail, got $errors")
    }

    @ParameterizedTest // Ignite 物理缓存查找区分大小写，不能接受会使固定监听器失联的近似名称。
    @MethodSource("caseVariantNames")
    fun `validation rejects case variants of physical cache names`(section: String, name: String) {
        val config = validConfig(section, JsonObject().put("rules", JsonObject().put("name", name)))

        assertTrue(ConfigValidator().validate(config).errors.any {
            it.contains("$section.cacheConfiguration") && it.contains("RULES")
        })
    }

    @ParameterizedTest // 校验实际启用 profile 的 WAL，而不是固定校验未使用的 cluster 配置。
    @ValueSource(strings = ["igniteCluster", "igniteStandalone"])
    fun `validation checks WAL settings of the active Ignite profile`(section: String) {
        val config = validConfig(section)
        val active = if (section == "igniteCluster") config.igniteCluster else config.igniteStandalone
        val invalid = active.copy(dataStorageConfiguration = active.dataStorageConfiguration.copy(walSegments = 1))
        val selected = if (section == "igniteCluster") config.copy(igniteCluster = invalid)
            else config.copy(igniteStandalone = invalid)

        assertTrue(ConfigValidator().validate(selected).errors.any { it.contains("WAL segments") })
    }

    @ParameterizedTest // 未启用 profile 的坏缓存名及 WAL 不应阻止当前合法配置启动。
    @ValueSource(strings = ["igniteCluster", "igniteStandalone"])
    fun `validation ignores storage settings of the inactive Ignite profile`(section: String) {
        val config = validConfig(section)
        val inactive = IgniteConfig.fromJson(JsonObject()
            .put("cacheConfiguration", JsonObject().put("sessions", JsonObject().put("name", "SUBSCRIBE_ACL")))
            .put("dataStorageConfiguration", JsonObject().put("walSegments", 1)))
        val selected = if (section == "igniteCluster") config.copy(igniteStandalone = inactive)
            else config.copy(igniteCluster = inactive)

        val result = ConfigValidator().validate(selected)

        assertTrue(result.isValid, "Inactive storage must not reject the active configuration: ${result.errors}")
    }

    private fun validConfig(section: String, caches: JsonObject = JsonObject()): TaiyiConfig = TaiyiConfig.fromJson(
        JsonObject()
            .put("api", JsonObject().put("jwt", JsonObject().put("secret", "a".repeat(32))))
            .put("vertx", JsonObject().put("cluster", JsonObject().put("enabled", section == "igniteCluster")))
            .put(section, JsonObject().put("cacheConfiguration", caches))
    )

    private fun cacheNames(caches: CacheConfigurations): List<String> = listOf(
        caches.clients.name, caches.sessions.name, caches.retainedMessages.name,
        caches.subscriptions.name, caches.inflightMessages.name, caches.loginAuth.name,
        caches.publishAcl.name, caches.subscribeAcl.name, caches.rules.name,
        caches.actionConfigs.name, caches.connectorConfigs.name
    )

    companion object {
        private val expectedNames = linkedMapOf(
            "clients" to "CLIENTS", "sessions" to "SESSIONS", "retainedMessages" to "RETAINED_MESSAGES",
            "subscriptions" to "SUBSCRIPTIONS", "inflightMessages" to "INFLIGHT_MESSAGES",
            "loginAuth" to "LOGIN_AUTH", "publishAcl" to "PUBLISH_ACL", "subscribeAcl" to "SUBSCRIBE_ACL",
            "rules" to "RULES", "actionConfigs" to "ACTION_CONFIGS", "connectorConfigs" to "CONNECTOR_CONFIGS"
        )

        @JvmStatic
        fun invalidCacheNames(): List<Arguments> = listOf("igniteCluster", "igniteStandalone").flatMap { section ->
            expectedNames.map { (field, expected) -> Arguments.of(section, field, expected) }
        }

        @JvmStatic
        fun caseVariantNames(): List<Arguments> = listOf("igniteCluster", "igniteStandalone").flatMap { section ->
            listOf("rules", "Rules").map { Arguments.of(section, it) }
        }
    }
}
