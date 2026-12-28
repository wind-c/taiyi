package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource

class ProviderConfigValidationTest {
    @ParameterizedTest // 两种启动模式均明确拒绝 Hazelcast、未知及空 provider，诊断标明具体字段。
    @MethodSource("unsupportedProviders")
    fun `validation rejects unsupported providers before startup`(clustered: Boolean, field: String, provider: String) {
        val json = validConfigJson(clustered)
        if (field == "vertx.storageType") json.getJsonObject("vertx").put("storageType", provider)
        else json.getJsonObject("vertx").getJsonObject("cluster").put("clusterManager", provider)

        val result = ConfigValidator().validate(TaiyiConfig.fromJson(json))

        assertTrue(result.errors.any { it.contains(field) && it.contains("Hazelcast") && it.contains("Ignite") },
            "Expected an unsupported provider error, got ${result.errors}")
    }

    @ParameterizedTest // Provider 分派原本忽略大小写，合法的 Ignite 拼写保持兼容。
    @MethodSource("supportedProviders")
    fun `validation accepts supported Ignite providers`(clustered: Boolean, provider: String) {
        val json = validConfigJson(clustered)
        json.getJsonObject("vertx").put("storageType", provider)
            .getJsonObject("cluster").put("clusterManager", provider)

        val result = ConfigValidator().validate(TaiyiConfig.fromJson(json))

        assertTrue(result.isValid, "Supported Ignite providers must pass: ${result.errors}")
    }

    // 启用集群时只接受精确的 full/sharding 模式，禁用时保留闲置模式原文且不产生该字段错误。
    @Test
    fun `validation rejects unknown enabled cluster modes and preserves disabled idle modes`() {
        for (mode in listOf("unknown", "FULL", "")) {
            val json = validConfigJson(true)
            json.getJsonObject("vertx").getJsonObject("cluster").put("clusterMode", mode)
            val result = ConfigValidator().validate(TaiyiConfig.fromJson(json))

            assertTrue(result.errors.any { it.contains("vertx.cluster.clusterMode") },
                "Enabled clusterMode='$mode' must produce a vertx.cluster.clusterMode error, got: ${result.errors}")

            val disabledJson = validConfigJson(false)
            disabledJson.getJsonObject("vertx").getJsonObject("cluster").put("clusterMode", mode)
            val disabled = TaiyiConfig.fromJson(disabledJson)
            val disabledResult = ConfigValidator().validate(disabled)
            assertEquals(mode, disabled.vertx.cluster.clusterMode, "Disabled idle clusterMode must retain its literal value")
            assertFalse(disabledResult.errors.any { it.contains("vertx.cluster.clusterMode") },
                "Disabled idle clusterMode='$mode' must not produce a cluster mode error, got: ${disabledResult.errors}")
        }

        for (mode in listOf("full", "sharding")) {
            val json = validConfigJson(true)
            json.getJsonObject("vertx").getJsonObject("cluster").put("clusterMode", mode)
            val result = ConfigValidator().validate(TaiyiConfig.fromJson(json))

            assertFalse(result.errors.any { it.contains("vertx.cluster.clusterMode") },
                "Enabled supported clusterMode='$mode' must remain valid, got: ${result.errors}")
        }
    }

    // HA 仅在集群和 HA 两个开关都开启时生效，禁用集群时不隐式启用 HA。
    @Test
    fun `clustered Vertx options honor the explicit HA switch`() {
        val scenarios = listOf(
            Triple(true, false, false),
            Triple(true, true, true),
            Triple(false, true, false),
            Triple(false, false, false)
        )
        for ((clustered, ha, expected) in scenarios) {
            val config = VertxConfig.fromJson(JsonObject().put("cluster",
                JsonObject().put("enabled", clustered).put("ha", ha)))

            assertEquals(expected, config.toClusteredVertxOptions().isHAEnabled,
                "cluster.enabled=$clustered and cluster.ha=$ha must produce HA=$expected")
            assertFalse(config.toStandaloneVertxOptions().isHAEnabled,
                "Standalone options must keep HA disabled")
        }
    }

    private fun validConfigJson(clustered: Boolean): JsonObject = JsonObject()
            .put("api", JsonObject().put("jwt", JsonObject().put("secret", "a".repeat(32))))
            .put("vertx", JsonObject().put("cluster", JsonObject().put("enabled", clustered)))

    companion object {
        @JvmStatic
        fun unsupportedProviders(): List<Arguments> = listOf(false, true).flatMap { clustered ->
            listOf("vertx.cluster.clusterManager", "vertx.storageType").flatMap { field ->
                listOf("hazelcast", "HaZeLcAsT", "unsupported", "").map { Arguments.of(clustered, field, it) }
            }
        }

        @JvmStatic
        fun supportedProviders(): List<Arguments> = listOf(false, true).flatMap { clustered ->
            listOf("ignite", "Ignite", "IGNITE").map { Arguments.of(clustered, it) }
        }
    }
}
