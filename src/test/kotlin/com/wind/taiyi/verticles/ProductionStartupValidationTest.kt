package com.wind.taiyi.verticles

import com.wind.taiyi.config.ConfigLoader
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CompletableDeferred
import kotlinx.coroutines.NonCancellable
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withContext
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class ProductionStartupValidationTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest // 不初始化 Application 全局状态，密钥校验必须先于子 Verticle 构造和存储访问。
    @ValueSource(strings = ["shipped-example", "unresolved-placeholder"])
    fun `production Main deployment rejects unsafe JWT before creating children`(source: String) {
        val variable = uniqueVariable()
        val secret = unsafeSecret(source, variable)
        withProductionVertx(mapOf(variable to null)) { vertx ->
            val ssl = JsonObject().put("enabled", true)
                .put("keyStore", "startup-test.p12").put("keyStorePassword", "test-keystore-pass")
            val config = JsonObject()
                .put("mqtt", JsonObject().put("allowAnonymous", false).put("checkAuthorization", true)
                    .put("tcp", JsonObject().put("ssl", ssl))
                    .put("websocket", JsonObject().put("ssl", ssl)))
                .put("api", JsonObject().put("ssl", ssl).put("jwt", JsonObject().put("secret", secret)))

            val result = runCatching {
                vertx.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(config)).coAwait()
            }

            assertAll(
                { assertRejectedJwt(result, secret) },
                { assertTrue(vertx.deploymentIDs().isEmpty(), "Invalid production configuration must leave no deployments") }
            )
        }
    }

    @ParameterizedTest // 外部生产配置在返回前拒绝示例值及未解析的注入占位符，异常不得泄露密钥。
    @ValueSource(strings = ["shipped-example", "unresolved-placeholder"])
    fun `external production loading rejects unsafe JWT with a field path`(source: String) {
        val variable = uniqueVariable()
        val secret = unsafeSecret(source, variable)
        writeProductionJwt(secret)

        withProductionVertx(mapOf(variable to null)) { vertx ->
            val result = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }

            assertRejectedJwt(result, secret)
        }
    }

    @Test // 唯一系统属性注入足够长的密钥后，公开加载入口应允许生产配置通过。
    fun `external production loading accepts a sufficiently long injected JWT key`() {
        val variable = uniqueVariable()
        val secret = "production-startup-key-${UUID.randomUUID()}"
        writeProductionJwt("\${$variable}")

        withProductionVertx(mapOf(variable to secret)) { vertx ->
            val config = ConfigLoader.loadAndValidateExternalConfig(vertx)

            assertTrue(config.api.jwt.secret == secret, "Production loading must resolve the injected JWT value")
        }
    }

    // Main 应在访问 Application 或部署子 Verticle 前拒绝非法健康范围，并保留精确字段错误。
    @Test
    fun `production Main rejects invalid health ranges before creating children`() {
        withProductionVertx(emptyMap()) { vertx ->
            val secret = "production-startup-key-${UUID.randomUUID()}"
            val ssl = JsonObject().put("enabled", true)
                .put("keyStore", "startup-test.p12").put("keyStorePassword", "test-keystore-pass")
            val base = JsonObject()
                .put("mqtt", JsonObject().put("allowAnonymous", false).put("checkAuthorization", true)
                    .put("tcp", JsonObject().put("ssl", ssl))
                    .put("websocket", JsonObject().put("ssl", ssl)))
                .put("api", JsonObject().put("ssl", ssl).put("jwt", JsonObject().put("secret", secret)))
            val invalidRanges = listOf(
                Triple("port", -1, "health.port must be between 0 and 65535"),
                Triple("port", 65536, "health.port must be between 0 and 65535"),
                Triple("timeoutMs", 0, "health.timeoutMs must be greater than 0"),
                Triple("timeoutMs", -1, "health.timeoutMs must be greater than 0"),
                Triple("cacheSeconds", -1, "health.cacheSeconds must not be negative")
            )
            val settlements = mutableListOf<CompletableDeferred<Result<String>>>()
            val observed = mutableSetOf<CompletableDeferred<Result<String>>>()
            var primaryFailure: Throwable? = null
            try {
                for ((field, value, expectedMessage) in invalidRanges) {
                    val health = JsonObject().put("enabled", true).put("port", 0)
                        .put("timeoutMs", 1).put("cacheSeconds", 0).put(field, value)
                    val settled = CompletableDeferred<Result<String>>()
                    val deployment = vertx.deployVerticle(MainVerticle(),
                        DeploymentOptions().setConfig(base.copy().put("health", health)))
                    settlements.add(settled)
                    deployment.onComplete { result ->
                        settled.complete(if (result.succeeded()) Result.success(result.result()) else Result.failure(result.cause()))
                    }
                    val result = settled.await()
                    observed.add(settled)
                    val failure = result.exceptionOrNull() ?: throw AssertionError(
                        "Main must reject health.$field=$value before creating children")
                    if (failure !is IllegalArgumentException || failure.cause != null || failure.suppressed.isNotEmpty()) {
                        throw failure
                    }
                    assertEquals(expectedMessage, failure.message,
                        "Main must preserve the exact health range validation failure")
                    assertFalse(failure.message.orEmpty().contains(secret), "The failure must not disclose the JWT value")
                }
                assertTrue(vertx.deploymentIDs().isEmpty(), "Invalid health configuration must leave no Main or child deployments")
            } catch (failure: Throwable) {
                primaryFailure = failure
                throw failure
            } finally {
                val cleanupFailure = withContext(NonCancellable) {
                    val failures = mutableListOf<Throwable>()
                    val successfulDeployments = mutableSetOf<String>()
                    settlements.forEach { settled ->
                        runCatching {
                            val result = settled.await()
                            result.getOrNull()?.let { successfulDeployments.add(it) }
                            if (settled !in observed) result.exceptionOrNull()?.let { failures.add(it) }
                        }.onFailure { failures.add(it) }
                    }
                    successfulDeployments.forEach { id ->
                        runCatching { if (id in vertx.deploymentIDs()) vertx.undeploy(id).coAwait() }
                            .onFailure { failures.add(it) }
                    }
                    failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
                }
                if (cleanupFailure != null) {
                    primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
                }
            }
        }
    }

    // Main 应在访问 Application 或打开 TLS 材料前拒绝未知集群模式，且每轮失败都不留下部署。
    @Test
    fun `production Main rejects unknown enabled cluster modes before creating children`() {
        withProductionVertx(emptyMap()) { vertx ->
            val secret = "production-startup-key-${UUID.randomUUID()}"
            val ssl = JsonObject().put("enabled", true)
                .put("keyStore", "startup-test.p12").put("keyStorePassword", "test-keystore-pass")
            val base = JsonObject()
                .put("mqtt", JsonObject().put("allowAnonymous", false).put("checkAuthorization", true)
                    .put("tcp", JsonObject().put("ssl", ssl))
                    .put("websocket", JsonObject().put("ssl", ssl)))
                .put("api", JsonObject().put("ssl", ssl).put("jwt", JsonObject().put("secret", secret)))
            val settlements = mutableListOf<CompletableDeferred<Result<String>>>()
            val observed = mutableSetOf<CompletableDeferred<Result<String>>>()
            var primaryFailure: Throwable? = null
            try {
                for (mode in listOf("unknown", "FULL", "")) {
                    val cluster = JsonObject().put("enabled", true).put("clusterMode", mode)
                    val config = base.copy().put("vertx", JsonObject().put("cluster", cluster))
                    val settled = CompletableDeferred<Result<String>>()
                    val deployment = vertx.deployVerticle(MainVerticle(), DeploymentOptions().setConfig(config))
                    settlements.add(settled)
                    deployment.onComplete { result ->
                        settled.complete(if (result.succeeded()) Result.success(result.result()) else Result.failure(result.cause()))
                    }
                    val result = settled.await()
                    observed.add(settled)
                    val failure = result.exceptionOrNull() ?: throw AssertionError(
                        "Main must reject enabled vertx.cluster.clusterMode='$mode' before creating children")
                    if (failure.javaClass != IllegalArgumentException::class.java || failure.cause != null || failure.suppressed.isNotEmpty()) {
                        throw failure
                    }
                    assertEquals("vertx.cluster.clusterMode must be full or sharding", failure.message,
                        "Main must preserve the exact field-qualified cluster mode failure")
                    assertFalse(failure.message.orEmpty().contains(secret), "The failure must not disclose the JWT value")
                    assertTrue(vertx.deploymentIDs().isEmpty(), "Invalid clusterMode='$mode' must leave no Main or child deployments")
                }
            } catch (failure: Throwable) {
                primaryFailure = failure
                throw failure
            } finally {
                val cleanupFailure = withContext(NonCancellable) {
                    val failures = mutableListOf<Throwable>()
                    val successfulDeployments = mutableSetOf<String>()
                    settlements.forEach { settled ->
                        runCatching {
                            val result = settled.await()
                            result.getOrNull()?.let { successfulDeployments.add(it) }
                            if (settled !in observed) result.exceptionOrNull()?.let { failures.add(it) }
                        }.onFailure { failures.add(it) }
                    }
                    successfulDeployments.forEach { id ->
                        runCatching { if (id in vertx.deploymentIDs()) vertx.undeploy(id).coAwait() }
                            .onFailure { failures.add(it) }
                    }
                    failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
                }
                if (cleanupFailure != null) {
                    primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
                }
            }
        }
    }

    private fun writeProductionJwt(secret: String) {
        val profileDirectory = Files.createDirectories(directory.resolve("production"))
        Files.writeString(profileDirectory.resolve("mqtt.yaml"), """
            mqtt:
              allowAnonymous: false
              checkAuthorization: true
              tcp:
                ssl:
                  enabled: true
                  keyStore: startup-test.p12
                  keyStorePassword: test-keystore-pass
              websocket:
                ssl:
                  enabled: true
                  keyStore: startup-test.p12
                  keyStorePassword: test-keystore-pass
        """.trimIndent())
        Files.writeString(profileDirectory.resolve("api.yaml"), """
            api:
              ssl:
                enabled: true
                keyStore: startup-test.p12
                keyStorePassword: test-keystore-pass
              jwt:
                secret: '$secret'
        """.trimIndent())
    }

    private fun unsafeSecret(source: String, variable: String): String = when (source) {
        "shipped-example" -> "change-this-jwt-secret-before-production-use-please"
        "unresolved-placeholder" -> "\${$variable}"
        else -> error("Unknown unsafe JWT source")
    }

    private fun assertRejectedJwt(result: Result<*>, secret: String) {
        assertTrue(result.isFailure, "Unsafe production JWT configuration must fail")
        val failure = requireNotNull(result.exceptionOrNull())
        val messages = generateSequence(failure) { it.cause }.map { it.message.orEmpty() }.toList()
        assertTrue(messages.any { it.contains("api.jwt.secret") }, "The failure must identify api.jwt.secret")
        assertFalse(messages.any { it.contains(secret) }, "The failure must not disclose the JWT value")
    }

    private fun uniqueVariable(): String = "TAIYI_STARTUP_JWT_${UUID.randomUUID().toString().replace("-", "")}"

    private fun withProductionVertx(
        properties: Map<String, String?>,
        test: suspend (Vertx) -> Unit
    ) = runBlocking<Unit> {
        val overrides = mapOf<String, String?>(
            "config.dir" to directory.toString(),
            "environment" to "production"
        ) + properties
        val previous = overrides.mapValues { (name, _) -> System.getProperty(name) }
        val vertx = Vertx.vertx()
        try {
            overrides.forEach { (name, value) ->
                if (value == null) System.clearProperty(name) else System.setProperty(name, value)
            }
            withTimeout(5_000) { test(vertx) }
        } finally {
            try {
                withTimeout(5_000) { vertx.close().coAwait() }
            } finally {
                previous.forEach { (name, value) ->
                    if (value == null) System.clearProperty(name) else System.setProperty(name, value)
                }
            }
        }
    }
}
