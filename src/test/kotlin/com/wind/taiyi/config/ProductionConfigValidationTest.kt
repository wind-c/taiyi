package com.wind.taiyi.config

import io.vertx.core.json.JsonObject
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import org.junit.jupiter.params.provider.NullAndEmptySource
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import java.util.stream.Stream

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class ProductionConfigValidationTest {
    @ParameterizedTest // 生产 profile 必须拒绝空、过短、未解析或仓库示例中的 JWT 密钥。
    @ValueSource(strings = ["", "short-test-key", "taiyi-mqtt-broker-secret-key",
        "change-this-jwt-secret-before-production-use-please",
        "change-this-fallback-jwt-secret-before-production", "\${UNSET_JWT_SECRET_01G}"])
    fun `production validation rejects unsafe JWT keys with a field path`(secret: String) = withEnvironment("production") {
        val config = validConfig(secret)

        val result = ConfigValidator().validate(config)

        assertTrue(result.errors.any { it.contains("api.jwt.secret") }, "Expected a JWT field error")
    }

    @ParameterizedTest // 三种已声明启用的 SSL 配置必须拒绝缺失、占位及示例 store 凭据。
    @MethodSource("unsafeTlsFields")
    fun `production rejects unsafe declared TLS store settings`(path: String, field: String, value: String) = withEnvironment("production") {
        val ssl = validSsl().put(field, value)
        val config = withSsl(path, ssl)

        val result = ConfigValidator().validate(config)

        assertTrue(result.errors.any { it.contains("$path.$field") }, "Expected the configured TLS field to be rejected")
        if (value.isNotBlank()) assertFalse(result.errors.any { it.contains(value) }, "Validation must not disclose a TLS setting")
    }

    @ParameterizedTest // 显式开发允许关闭 TLS；未配置 seed 用户和 Redis 空密码仍为可选配置。
    @ValueSource(strings = ["mqtt.tcp.ssl", "mqtt.websocket.ssl", "api.ssl"])
    fun `development permits disabled TLS defaults and optional credentials`(path: String) = withEnvironment("development") {
        val config = withSsl(path, validSsl().put("enabled", false)
            .put("keyStorePassword", "changeit").put("trustStorePassword", "\${UNSET_DISABLED_TLS_01G}"))
        val optional = config.copy(security = withMemoryUsers(emptyList()).security,
            integrations = config.integrations.copy(redis = config.integrations.redis.copy(enabled = true, password = "")))

        val result = ConfigValidator().validate(optional)

        assertTrue(result.isValid, "Explicit development must permit disabled TLS and optional credentials")
    }

    @ParameterizedTest // 启用 SSL 时 truststore 可以不配置；只有显式配置时才校验其密码。
    @ValueSource(strings = ["mqtt.tcp.ssl", "mqtt.websocket.ssl", "api.ssl"])
    fun `production permits enabled TLS without an optional truststore`(path: String) = withEnvironment("production") {
        val config = withSsl(path, validSsl().put("trustStore", "").put("trustStorePassword", ""))

        assertTrue(ConfigValidator().validate(config).isValid, "An absent truststore must remain optional")
    }

    @Test // 合法的 bootstrap 密码和空 provider 列表均允许，不凭空要求启动时必须创建用户。
    fun `production permits explicit bootstrap passwords and existing storage users`() = withEnvironment("production") {
        assertTrue(ConfigValidator().validate(withMemoryUsers(listOf(
            mapOf("username" to "configured-account", "password" to "unique-test-bootstrap-password")
        ))).isValid, "Explicit bootstrap credentials must pass")
        assertTrue(ConfigValidator().validate(validConfig()).isValid, "Existing storage users need no seed provider")
    }

    @ParameterizedTest // 仅显式 development 及其规范化变体保留示例配置兼容行为。
    @ValueSource(strings = ["development", " Development "])
    fun `explicit development profiles retain existing example credential behavior`(environment: String) = withEnvironment(environment) {
        val config = withMemoryUsers(listOf(mapOf("username" to "admin", "password" to "admin123")))
        val development = config.copy(api = config.api.copy(
            jwt = config.api.jwt.copy(secret = "change-this-jwt-secret-before-production-use-please"),
            ssl = SslConfig.fromJson(validSsl().put("keyStorePassword", "changeit"))
        ))

        assertTrue(ConfigValidator().validate(development).isValid, "Explicit development must retain example credential behavior")
    }

    private fun validSsl(): JsonObject = JsonObject().put("enabled", true)
        .put("keyStore", "broker.p12").put("keyStorePassword", "test-keystore-pass")
        .put("trustStore", "trust.p12").put("trustStorePassword", "test-truststore-pass")

    private fun withSsl(path: String, json: JsonObject): TaiyiConfig {
        val config = validConfig()
        val ssl = SslConfig.fromJson(json)
        return when (path) {
            "mqtt.tcp.ssl" -> config.copy(mqtt = config.mqtt.copy(tcp = config.mqtt.tcp.copy(ssl = ssl)))
            "mqtt.websocket.ssl" -> config.copy(mqtt = config.mqtt.copy(websocket = config.mqtt.websocket.copy(ssl = ssl)))
            "api.ssl" -> config.copy(api = config.api.copy(ssl = ssl))
            else -> error("Unknown TLS block")
        }
    }

    @ParameterizedTest // memory seed 会用于 API 登录，匿名 MQTT 也不能允许空、示例或占位密码。
    @NullAndEmptySource
    @ValueSource(strings = [" ", "admin123", "client123", "prefix-\${UNSET_SEED_PASSWORD_01G}"])
    fun `production rejects unsafe bootstrap passwords in maps and JsonObjects`(password: String?) = withEnvironment("production") {
        val row = mapOf("username" to "custom-account", "password" to password)
        for (user in listOf(row, JsonObject(row))) {
            val config = withMemoryUsers(listOf(user))

            val result = ConfigValidator().validate(config)

            assertTrue(result.errors.any { it.contains("security.authentication.providers[0].config.users[0].password") },
                "Expected the configured bootstrap password field to be rejected")
            if (!password.isNullOrBlank()) {
                assertFalse(result.errors.any { it.contains(password) }, "Validation must not disclose a bootstrap password")
            }
        }
    }

    private fun withMemoryUsers(users: List<Any>): TaiyiConfig {
        val config = validConfig()
        return config.copy(security = config.security.copy(authentication = AuthenticationConfig(
            listOf(AuthProviderConfig("memory", mapOf("users" to users)))
        )))
    }

    private fun validConfig(secret: String = "production-test-key-at-least-32-characters"): TaiyiConfig = TaiyiConfig.fromJson(JsonObject()
        .put("mqtt", JsonObject()
            .put("allowAnonymous", false)
            .put("checkAuthorization", true)
            .put("tcp", JsonObject().put("ssl", validSsl()))
            .put("websocket", JsonObject().put("ssl", validSsl())))
        .put("api", JsonObject()
            .put("ssl", validSsl())
            .put("jwt", JsonObject().put("secret", secret))))

    private fun <T> withEnvironment(environment: String, action: () -> T): T {
        val previous = System.getProperty("environment")
        return try {
            System.setProperty("environment", environment)
            action()
        } finally {
            if (previous == null) System.clearProperty("environment") else System.setProperty("environment", previous)
        }
    }

    companion object {
        @JvmStatic
        fun unsafeTlsFields(): Stream<Arguments> = listOf("mqtt.tcp.ssl", "mqtt.websocket.ssl", "api.ssl").flatMap { path ->
            listOf("keyStore" to "", "keyStore" to "\${UNSET_KEYSTORE_01G}",
                "keyStorePassword" to "", "keyStorePassword" to "changeit", "keyStorePassword" to "\${UNSET_KEYSTORE_PASS_01G}",
                "trustStore" to "\${UNSET_TRUSTSTORE_01G}", "trustStorePassword" to "",
                "trustStorePassword" to "changeit", "trustStorePassword" to "\${UNSET_TRUSTSTORE_PASS_01G}")
                .map { (field, value) -> Arguments.of(path, field, value) }
        }.stream()
    }
}
