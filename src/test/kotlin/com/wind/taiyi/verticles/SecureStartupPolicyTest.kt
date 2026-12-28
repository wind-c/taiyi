package com.wind.taiyi.verticles

import com.wind.taiyi.config.ConfigLoader
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.json.JsonArray
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.NullSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.nio.file.Files
import java.nio.file.Path

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class SecureStartupPolicyTest {
    @TempDir
    lateinit var directory: Path

    @Test // TLS 和 ACL 均已启用、密钥已配置时，匿名 MQTT 仍必须单独被生产加载入口拒绝。
    fun `production loading rejects anonymous MQTT even with ACL and TLS enabled`() {
        val config = secureConfig()
        config.getJsonObject("mqtt").put("allowAnonymous", true)
        writeConfig(config)

        withVertx("production") { vertx ->
            val result = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }

            assertRejected(result, "mqtt.allowAnonymous")
        }
    }

    @Test // security.authorization.enabled 不是运行时 MQTT ACL 开关，不能替代 checkAuthorization。
    fun `production loading rejects disabled MQTT ACL even when security authorization is enabled`() {
        val config = secureConfig()
        config.getJsonObject("mqtt").put("checkAuthorization", false)
        config.put("security", JsonObject().put("authorization", JsonObject().put("enabled", true)))
        writeConfig(config)

        withVertx("production") { vertx ->
            val result = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }

            assertRejected(result, "mqtt.checkAuthorization")
        }
    }

    @ParameterizedTest // 每个监听入口都必须加密；其他入口的 TLS 不能保护当前明文监听。
    @ValueSource(strings = ["mqtt.tcp.ssl", "mqtt.websocket.ssl", "api.ssl"])
    fun `production loading rejects each plaintext listener independently`(path: String) {
        val config = secureConfig()
        val ssl = path.split('.').fold(config) { json, field -> json.getJsonObject(field) }
        ssl.put("enabled", false)
        writeConfig(config)

        withVertx("production") { vertx ->
            val result = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }

            assertRejected(result, "$path.enabled")
        }
    }

    @Test // 未显式选择 development 时，默认加载不能放宽生产安全边界。
    fun `loading without an explicit profile rejects anonymous MQTT`() {
        val config = secureConfig()
        config.getJsonObject("mqtt").put("allowAnonymous", true)
        writeConfig(config)

        withVertx(null) { vertx ->
            val result = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }

            assertRejected(result, "mqtt.allowAnonymous")
        }
    }

    @ParameterizedTest // 直接部署 Main 同样必须先拒绝风险项，不能由存储未初始化或监听失败冒充安全拒绝。
    @ValueSource(strings = ["mqtt.allowAnonymous", "mqtt.checkAuthorization", "mqtt.tcp.ssl.enabled",
        "mqtt.websocket.ssl.enabled", "api.ssl.enabled"])
    fun `production Main rejects each unsafe setting before acquiring child resources`(field: String) {
        val config = unsafeConfig(field)

        withVertx("production") { vertx ->
            assertMainRejectedWithoutListeners(vertx, config, field)
        }
    }

    @Test // 通过 Main 入口绕过 loader 时，未设置 profile 也不能隐式进入开发模式。
    fun `Main without an explicit profile rejects anonymous MQTT before acquiring resources`() {
        val config = unsafeConfig("mqtt.allowAnonymous")

        withVertx(null) { vertx ->
            assertMainRejectedWithoutListeners(vertx, config, "mqtt.allowAnonymous")
        }
    }

    @ParameterizedTest // 安全默认值和显式生产模式均选择 production 目录，并接受全部安全项有效的配置。
    @NullSource
    @ValueSource(strings = ["production"])
    fun `safe loading with default or explicit production uses the production profile`(environment: String?) {
        writeConfig(secureConfig())
        val profile = secureConfig()
        profile.getJsonObject("api").getJsonObject("jwt").put("issuer", "production-profile-marker")
        writeConfig(profile, "production")

        withVertx(environment) { vertx ->
            val loaded = ConfigLoader.loadAndValidateExternalConfig(vertx)

            assertEquals("production-profile-marker", loaded.api.jwt.issuer)
            assertEquals(SECRET, loaded.api.jwt.secret)
            assertFalse(loaded.mqtt.allowAnonymous)
            assertTrue(loaded.mqtt.checkAuthorization)
            assertTrue(loaded.mqtt.tcp.ssl.enabled && loaded.mqtt.websocket.ssl.enabled && loaded.api.ssl.enabled)
        }
    }

    @ParameterizedTest // 内置生产名称的目录选择与安全校验使用相同的 trim/忽略大小写规则。
    @ValueSource(strings = ["PRODUCTION", " production ", "PrOdUcTiOn"])
    fun `production profile normalization selects its directory and retains strict validation`(environment: String) {
        writeConfig(secureConfig())
        val profile = secureConfig()
        profile.getJsonObject("api").getJsonObject("jwt").put("issuer", "normalized-production-marker")
        writeConfig(profile, "production")

        withVertx(environment) { vertx ->
            val loaded = ConfigLoader.loadAndValidateExternalConfig(vertx)
            assertEquals("normalized-production-marker", loaded.api.jwt.issuer)

            profile.getJsonObject("mqtt").put("allowAnonymous", true)
            writeConfig(profile, "production")
            assertRejected(runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }, "mqtt.allowAnonymous")
        }
    }

    @ParameterizedTest // 仅显式 development 允许匿名、关闭 ACL、三个明文入口及示例凭据，目录仍一致。
    @ValueSource(strings = ["development", "DEVELOPMENT", " development "])
    fun `explicit development normalization selects its directory and permits example settings`(environment: String) {
        writeConfig(secureConfig())
        val profile = developmentConfig()
        profile.getJsonObject("api").getJsonObject("jwt").put("issuer", "development-profile-marker")
        writeConfig(profile, "development")

        withVertx(environment) { vertx ->
            val loaded = ConfigLoader.loadAndValidateExternalConfig(vertx)

            assertEquals("development-profile-marker", loaded.api.jwt.issuer)
            assertEquals(SAMPLE_SECRET, loaded.api.jwt.secret)
            assertTrue(loaded.mqtt.allowAnonymous)
            assertFalse(loaded.mqtt.checkAuthorization)
            assertFalse(loaded.mqtt.tcp.ssl.enabled || loaded.mqtt.websocket.ssl.enabled || loaded.api.ssl.enabled)
            val users = JsonObject(loaded.security.authentication.providers.single().config).getJsonArray("users")
            assertEquals("admin123", users.getJsonObject(0).getString("password"))
        }
    }

    @ParameterizedTest // 自定义名称保持原目录语义；前导空白与名称内空白可检测错误 trim，避免依赖大小写敏感文件系统。
    @ValueSource(strings = ["Qa-Blue", " Qa-Blue", "Qa Blue"])
    fun `custom profiles preserve their directory names and enforce production security`(environment: String) {
        writeConfig(secureConfig())
        val profile = secureConfig()
        profile.getJsonObject("api").getJsonObject("jwt").put("issuer", "custom-profile-marker")
        writeConfig(profile, environment)

        withVertx(environment) { vertx ->
            val loaded = ConfigLoader.loadAndValidateExternalConfig(vertx)
            assertEquals("custom-profile-marker", loaded.api.jwt.issuer)

            profile.getJsonObject("mqtt").put("allowAnonymous", true)
            writeConfig(profile, environment)
            assertRejected(runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }, "mqtt.allowAnonymous")
        }
    }

    @ParameterizedTest // 自定义或拼错的生产名称不能通过旧的“非 production 即开发”规则绕过密钥检查。
    @ValueSource(strings = ["Qa-Blue", "production-typo"])
    fun `custom profiles reject repository sample JWT secrets`(environment: String) {
        val config = secureConfig()
        config.getJsonObject("api").getJsonObject("jwt").put("secret", SAMPLE_SECRET)
        writeConfig(config)

        withVertx(environment) { vertx ->
            assertRejected(runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }, "api.jwt.secret", SAMPLE_SECRET)
        }
    }

    @ParameterizedTest // 空值不是 development 的别名，配置加载必须给出 environment 错误。
    @ValueSource(strings = ["", " ", "   "])
    fun `loading rejects explicitly empty or blank profiles`(environment: String) {
        writeConfig(secureConfig())

        withVertx(environment) { vertx ->
            assertRejected(runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }, "environment")
        }
    }

    @ParameterizedTest // Main 对无效 profile 采用同一拒绝策略，并在访问存储和创建监听前失败。
    @ValueSource(strings = ["", " ", "   "])
    fun `Main rejects explicitly empty or blank profiles before acquiring resources`(environment: String) {
        withVertx(environment) { vertx ->
            assertMainRejectedWithoutListeners(vertx, secureConfig(), "environment")
        }
    }

    private fun secureConfig(): JsonObject {
        val ssl = JsonObject().put("enabled", true)
            .put("keyStore", "broker.p12").put("keyStorePassword", "unique-keystore-password-03d")
        return JsonObject()
            .put("mqtt", JsonObject().put("allowAnonymous", false).put("checkAuthorization", true)
                .put("tcp", JsonObject().put("ssl", ssl.copy()))
                .put("websocket", JsonObject().put("ssl", ssl.copy())))
            .put("api", JsonObject().put("ssl", ssl.copy())
                .put("jwt", JsonObject().put("secret", SECRET)))
    }

    private fun developmentConfig(): JsonObject = secureConfig().apply {
        getJsonObject("mqtt").put("allowAnonymous", true).put("checkAuthorization", false)
        for (path in listOf("mqtt.tcp.ssl", "mqtt.websocket.ssl", "api.ssl")) {
            path.split('.').fold(this) { json, field -> json.getJsonObject(field) }
                .put("enabled", false).put("keyStorePassword", "changeit")
        }
        getJsonObject("api").getJsonObject("jwt").put("secret", SAMPLE_SECRET)
        put("security", JsonObject().put("authentication", JsonObject().put("providers", JsonArray().add(
            JsonObject().put("type", "memory").put("config", JsonObject().put("users", JsonArray().add(
                JsonObject().put("username", "admin").put("password", "admin123")
            )))
        ))))
    }

    private fun unsafeConfig(field: String): JsonObject = secureConfig().apply {
        when (field) {
            "mqtt.allowAnonymous" -> getJsonObject("mqtt").put("allowAnonymous", true)
            "mqtt.checkAuthorization" -> getJsonObject("mqtt").put("checkAuthorization", false)
            else -> field.removeSuffix(".enabled").split('.').fold(this) { json, name -> json.getJsonObject(name) }
                .put("enabled", false)
        }
    }

    private fun writeConfig(config: JsonObject, profile: String? = null) {
        val target = if (profile == null) directory else Files.createDirectories(directory.resolve(profile))
        Files.writeString(target.resolve("mqtt.yaml"), config.encodePrettily())
    }

    private suspend fun assertMainRejectedWithoutListeners(vertx: Vertx, config: JsonObject, field: String) {
        val ports = generateSequence { ServerSocket(0).use { it.localPort } }.distinct().take(3).toList()
        config.getJsonObject("mqtt").getJsonObject("tcp").put("port", ports[0]).put("host", "127.0.0.1")
        config.getJsonObject("mqtt").getJsonObject("websocket").put("port", ports[1]).put("host", "127.0.0.1")
        config.getJsonObject("api").put("port", ports[2])

        val result = runCatching {
            vertx.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(config)).coAwait()
        }

        assertRejected(result, field)
        assertTrue(vertx.deploymentIDs().isEmpty(), "Rejected startup must leave no deployments")
        for (port in ports) {
            ServerSocket().use { it.bind(InetSocketAddress("127.0.0.1", port)) }
        }
    }

    private fun assertRejected(result: Result<*>, field: String, protectedValue: String = SECRET) {
        assertTrue(result.isFailure, "Unsafe configuration must be rejected by the public startup boundary")
        val failure = requireNotNull(result.exceptionOrNull())
        val causes = generateSequence(failure) { it.cause }.toList()
        assertTrue(causes.any { it is IllegalStateException }, "Rejection must be a configuration error")
        assertFalse(causes.any { it is CancellationException }, "Timeout or cancellation is not a policy rejection")
        assertTrue(causes.any { it.message.orEmpty().contains(field) }, "Rejection must identify $field")
        assertTrue(causes.all { it.suppressed.isEmpty() }, "Expected rejection must not hide cleanup failures")
        assertFalse(causes.any { it.message.orEmpty().contains(protectedValue) }, "Rejection must not disclose the JWT key")
    }

    private fun withVertx(environment: String?, test: suspend (Vertx) -> Unit) = runBlocking<Unit> {
        val overrides = mapOf("config.dir" to directory.toString(), "environment" to environment)
        val previous = overrides.mapValues { (name, _) -> System.getProperty(name) }
        val vertx = Vertx.vertx()
        var testFailure: Throwable? = null
        try {
            overrides.forEach { (name, value) ->
                if (value == null) System.clearProperty(name) else System.setProperty(name, value)
            }
            withTimeout(10_000) { test(vertx) }
        } catch (failure: Throwable) {
            testFailure = failure
            throw failure
        } finally {
            val cleanupFailure = try {
                withContext(NonCancellable) { runCatching { vertx.close().coAwait() }.exceptionOrNull() }
            } finally {
                previous.forEach { (name, value) ->
                    if (value == null) System.clearProperty(name) else System.setProperty(name, value)
                }
            }
            if (cleanupFailure != null) {
                if (testFailure != null) testFailure.addSuppressed(cleanupFailure) else throw cleanupFailure
            }
        }
    }

    companion object {
        private const val SECRET = "production-policy-test-key-at-least-32-characters"
        private const val SAMPLE_SECRET = "change-this-jwt-secret-before-production-use-please"
    }
}
