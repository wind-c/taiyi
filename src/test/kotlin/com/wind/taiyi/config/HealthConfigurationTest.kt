package com.wind.taiyi.config

import com.wind.taiyi.verticles.MainVerticle
import com.wind.taiyi.verticles.api.HealthCheckVerticle
import io.vertx.core.DeploymentOptions
import io.vertx.core.Vertx
import io.vertx.core.Verticle
import io.vertx.core.eventbus.DeliveryOptions
import io.vertx.core.eventbus.ReplyException
import io.vertx.core.eventbus.ReplyFailure
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.CancellationException
import kotlinx.coroutines.CompletableDeferred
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
import java.net.BindException
import java.net.InetSocketAddress
import java.net.ServerSocket
import java.net.SocketTimeoutException
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.concurrent.TimeoutException

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class HealthConfigurationTest {
    @TempDir
    lateinit var directory: Path

    // 公共加载器应读取 health.yaml，并在 profile 局部覆盖时保留基础健康配置的兄弟字段。
    @Test
    fun `health YAML loads through the public loader and preserves base fields under a partial profile overlay`() = runBlocking {
        val profile = "health-configuration-${UUID.randomUUID()}"
        val profileDirectory = Files.createDirectory(directory.resolve(profile))
        Files.writeString(directory.resolve("health.yaml"), """
            health:
              enabled: true
              port: 19082
              path: /probe/live
              readyPath: /probe/ready
              timeoutMs: 2400
              cacheSeconds: 2
              detailedOutput: false
        """.trimIndent())
        Files.writeString(profileDirectory.resolve("health.yaml"), """
            health:
              timeoutMs: 1500
        """.trimIndent())

        val previousEnvironment = System.getProperty("environment")
        var vertx: Vertx? = null
        var primaryFailure: Throwable? = null
        try {
            System.setProperty("environment", profile)
            val runtime = Vertx.vertx().also { vertx = it }
            val config = withTimeout(10_000) { ConfigLoader.loadConfig(runtime, directory.toString()) }

            assertEquals(19082, config.health.port, "The public loader must include the real health YAML source")
            assertTrue(config.health.enabled)
            assertEquals("/probe/live", config.health.path)
            assertEquals("/probe/ready", config.health.readyPath)
            assertEquals(1500, config.health.timeoutMs)
            assertEquals(2, config.health.cacheSeconds)
            assertFalse(config.health.detailedOutput)
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val cleanupFailure = withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                runCatching { vertx?.close()?.coAwait() }.onFailure { failures.add(it) }
                runCatching {
                    if (previousEnvironment == null) System.clearProperty("environment")
                    else System.setProperty("environment", previousEnvironment)
                }.onFailure { failures.add(it) }
                failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
            }
            if (cleanupFailure != null) {
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    // 两个公共配置入口都应默认禁用存储缓存和详细输出，并保留现有健康端口及路径合同。
    @Test
    fun `public health configuration entry points default to uncached minimal probes`() {
        val entryPoints = listOf(
            "HealthConfig" to HealthConfig.fromJson(JsonObject()),
            "TaiyiConfig" to TaiyiConfig.fromJson(JsonObject()).health
        )
        entryPoints.forEach { (entryPoint, health) ->
            assertEquals(0, health.cacheSeconds, "$entryPoint must default to uncached storage readiness")
            assertFalse(health.detailedOutput, "$entryPoint must default to minimal probe output")
            assertTrue(health.enabled)
            assertEquals(8082, health.port)
            assertEquals(3000, health.timeoutMs)
            assertEquals("/health", health.path)
            assertEquals("/ready", health.readyPath)
        }
    }

    // 启用健康检查时，整数字段必须拒绝小数、溢出及错误类型，并通过完整字段路径报告错误。
    @Test
    fun `enabled health settings reject invalid integer representations without narrowing`() {
        for (field in listOf("port", "cacheSeconds", "timeoutMs")) {
            for (value in listOf(1.5, 4_294_967_297L, Long.MAX_VALUE, "8082", true)) {
                val json = JsonObject().put("enabled", true).put(field, value)
                val result = runCatching { HealthConfig.fromJson(json) }

                assertTrue(result.exceptionOrNull() is IllegalArgumentException,
                    "health.$field=$value must be rejected without narrowing or an unqualified type error")
                assertTrue(result.exceptionOrNull()?.message.orEmpty().contains("health.$field"),
                    "Configuration errors must identify health.$field")
            }
        }

        val valid = HealthConfig.fromJson(JsonObject().put("enabled", true).put("cacheSeconds", 2L))
        assertEquals(2, valid.cacheSeconds, "An integral Long inside the Int range remains valid")
    }

    // 公共校验入口应报告启用健康检查的非法范围，但不拒绝合法边界或禁用后的闲置整数字段。
    @Test
    fun `public validation reports enabled health numeric ranges and ignores disabled idle ranges`() {
        val invalidRanges = listOf("port" to -1, "port" to 65536, "timeoutMs" to 0,
            "timeoutMs" to -1, "cacheSeconds" to -1)
        for ((field, value) in invalidRanges) {
            val health = JsonObject().put("enabled", true).put(field, value)
            val errors = ConfigValidator().validate(TaiyiConfig.fromJson(JsonObject().put("health", health))).errors

            assertTrue(errors.any { it.contains("health.$field") },
                "Enabled health.$field=$value must produce a field-qualified range error, got: $errors")

            val disabled = health.copy().put("enabled", false)
            val disabledErrors = ConfigValidator().validate(
                TaiyiConfig.fromJson(JsonObject().put("health", disabled))).errors
            assertFalse(disabledErrors.any { it.contains("health.") },
                "Disabled idle health.$field=$value must not produce health range errors, got: $disabledErrors")
        }

        for (port in listOf(0, 65535)) {
            val health = JsonObject().put("enabled", true).put("port", port)
                .put("timeoutMs", 1).put("cacheSeconds", 0)
            val errors = ConfigValidator().validate(TaiyiConfig.fromJson(JsonObject().put("health", health))).errors

            assertFalse(errors.any { it.contains("health.") },
                "Valid health numeric boundaries must not produce health errors, got: $errors")
        }
    }

    // 直接部署健康 Verticle 也必须在启动监听前拒绝非法范围，并允许合法的动态端口配置。
    @Test
    fun `direct health deployment rejects invalid ranges before starting its listener`() = runBlocking {
        val vertx = Vertx.vertx()
        val settlements = mutableListOf<CompletableDeferred<Result<String>>>()
        val observed = mutableSetOf<CompletableDeferred<Result<String>>>()
        var primaryFailure: Throwable? = null

        suspend fun deploy(health: JsonObject): Result<String> {
            val settled = CompletableDeferred<Result<String>>()
            val deployment = vertx.deployVerticle(HealthCheckVerticle(), DeploymentOptions().setConfig(health))
            settlements.add(settled)
            deployment.onComplete { result ->
                settled.complete(if (result.succeeded()) Result.success(result.result()) else Result.failure(result.cause()))
            }
            val outcome = settled.await()
            observed.add(settled)
            return outcome
        }

        try {
            withTimeout(10_000) {
                val invalidRanges = listOf("timeoutMs" to 0, "timeoutMs" to -1,
                    "cacheSeconds" to -1, "port" to -1, "port" to 65536)
                for ((field, value) in invalidRanges) {
                    val health = JsonObject().put("enabled", true).put("port", 0).put(field, value)
                    val result = deploy(health)
                    val failure = result.exceptionOrNull() ?: throw AssertionError(
                        "Direct enabled health deployment must reject health.$field=$value before starting a listener")
                    if (failure !is IllegalArgumentException || failure.cause != null || failure.suppressed.isNotEmpty()) {
                        throw failure
                    }
                    assertTrue(failure.message.orEmpty().contains("health.$field"),
                        "Direct health validation errors must identify health.$field")
                }

                val accepted = deploy(JsonObject().put("enabled", true).put("port", 0)
                    .put("timeoutMs", 1).put("cacheSeconds", 0)).getOrThrow()
                assertTrue(accepted in vertx.deploymentIDs(), "Valid dynamic health configuration must actually deploy")
                withContext(NonCancellable) { vertx.undeploy(accepted).coAwait() }
                assertFalse(accepted in vertx.deploymentIDs())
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
                runCatching { vertx.close().coAwait() }.onFailure { failures.add(it) }
                failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
            }
            if (cleanupFailure != null) {
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    // 禁用健康检查的直接部署应忽略闲置范围且不绑定端口，fixture 持有的真实监听始终保持打开。
    @Test
    fun `disabled direct health deployment leaves its configured port untouched`() = runBlocking {
        val heldSocket = ServerSocket()
        var vertx: Vertx? = null
        var settlement: CompletableDeferred<Result<String>>? = null
        var observed = false
        var primaryFailure: Throwable? = null
        try {
            heldSocket.bind(InetSocketAddress("127.0.0.1", 0))
            val runtime = Vertx.vertx().also { vertx = it }
            withTimeout(10_000) {
                val health = JsonObject().put("enabled", false).put("port", heldSocket.localPort)
                    .put("timeoutMs", 0).put("cacheSeconds", -1)
                val settled = CompletableDeferred<Result<String>>()
                val deployment = runtime.deployVerticle(HealthCheckVerticle(), DeploymentOptions().setConfig(health))
                settlement = settled
                deployment.onComplete { result ->
                    settled.complete(if (result.succeeded()) Result.success(result.result()) else Result.failure(result.cause()))
                }
                val result = settled.await()
                observed = true
                result.exceptionOrNull()?.let { failure ->
                    val causes = generateSequence(failure) { it.cause }.toList()
                    val pureBindFailure = causes.last() is BindException && causes.all {
                        it.suppressed.isEmpty() && it !is CancellationException &&
                            it !is TimeoutException && it !is SocketTimeoutException
                    }
                    if (pureBindFailure) throw AssertionError(
                        "Disabled health deployment must succeed without binding its configured port", failure)
                    throw failure
                }
                val id = result.getOrThrow()
                assertTrue(id in runtime.deploymentIDs(), "Disabled health deployment must complete successfully")
                assertFalse(heldSocket.isClosed, "The occupied port remains owned by the fixture")
                withContext(NonCancellable) { runtime.undeploy(id).coAwait() }
                assertFalse(id in runtime.deploymentIDs(), "Disabled health deployment must support normal undeployment")
                assertFalse(heldSocket.isClosed, "Undeployment must leave the fixture listener open")
            }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val cleanupFailure = withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                runCatching {
                    val result = settlement?.await()
                    if (!observed) result?.exceptionOrNull()?.let { failures.add(it) }
                    result?.getOrNull()?.let { id ->
                        vertx?.let { runtime ->
                            if (id in runtime.deploymentIDs()) runtime.undeploy(id).coAwait()
                        }
                    }
                }.onFailure { failures.add(it) }
                runCatching { vertx?.close()?.coAwait() }.onFailure { failures.add(it) }
                runCatching { heldSocket.close() }.onFailure { failures.add(it) }
                failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
            }
            if (cleanupFailure != null) {
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    // 首个健康子部署绑定失败时，Main 与详情消费者都须回滚，同一端口随后可重复部署和释放。
    @Test
    fun `Main rolls back a health bind failure and direct health redeploys without retained consumers`() = runBlocking {
        val previousEnvironment = System.getProperty("environment")
        val vertx = Vertx.vertx()
        val settlements = mutableListOf<CompletableDeferred<Result<String>>>()
        val observed = mutableSetOf<CompletableDeferred<Result<String>>>()
        var primaryFailure: Throwable? = null

        suspend fun deploy(verticle: Verticle, configuration: JsonObject): Result<String> {
            val settled = CompletableDeferred<Result<String>>()
            val deployment = vertx.deployVerticle(verticle, DeploymentOptions().setConfig(configuration))
            settlements.add(settled)
            deployment.onComplete { result ->
                settled.complete(if (result.succeeded()) Result.success(result.result()) else Result.failure(result.cause()))
            }
            val outcome = settled.await()
            observed.add(settled)
            return outcome
        }

        suspend fun assertNoHandlers(address: String) {
            val failure = runCatching {
                vertx.eventBus().request<JsonObject>(address, JsonObject(),
                    DeliveryOptions().setLocalOnly(true).setSendTimeout(1_000)).coAwait()
            }.exceptionOrNull() ?: throw AssertionError("No local consumer may remain at $address")
            if (failure !is ReplyException || failure.cause != null || failure.suppressed.isNotEmpty()) throw failure
            assertEquals(ReplyFailure.NO_HANDLERS, failure.failureType(),
                "An unavailable local address must reject immediately rather than time out: $address")
        }

        fun healthConfiguration(port: Int): JsonObject = JsonObject().put("enabled", true)
            .put("detailedOutput", true).put("port", port)

        try {
            System.setProperty("environment", "development")
            withTimeout(10_000) {
                val port = ServerSocket().use { heldSocket ->
                    heldSocket.bind(InetSocketAddress("127.0.0.1", 0))
                    val healthPort = heldSocket.localPort
                    val result = deploy(MainVerticle(), JsonObject().put("health", healthConfiguration(healthPort)))
                    val failure = result.exceptionOrNull()
                        ?: throw AssertionError("Main must fail when its first health listener cannot bind")
                    val causes = generateSequence(failure) { it.cause }.toList()
                    if (causes.last() !is BindException || causes.any {
                            it.suppressed.isNotEmpty() || it is CancellationException ||
                                it is TimeoutException || it is SocketTimeoutException
                        }) throw failure
                    assertFalse(heldSocket.isClosed, "The occupied loopback port remains owned by the fixture")
                    assertTrue(vertx.deploymentIDs().isEmpty(), "Health bind failure must leave no Main or child deployment")
                    assertNoHandlers(MainVerticle.READINESS_ADDRESS)
                    assertNoHandlers(HealthCheckVerticle.DETAILS_ADDRESS)
                    healthPort
                }

                repeat(2) {
                    val id = deploy(HealthCheckVerticle(), healthConfiguration(port)).getOrThrow()
                    assertTrue(id in vertx.deploymentIDs(), "The released port must support a real health deployment")
                    val details = vertx.eventBus().request<JsonObject>(HealthCheckVerticle.DETAILS_ADDRESS, JsonObject(),
                        DeliveryOptions().setLocalOnly(true).setSendTimeout(1_000)).coAwait().body()
                    assertEquals("DOWN", details.getString("status"), "Direct health remains unready without a Main owner")
                    val components = details.getJsonArray("components")
                    assertEquals(1, components.size())
                    assertEquals("lifecycle", components.getJsonObject(0).getString("name"))
                    assertEquals("DOWN", components.getJsonObject(0).getString("status"))
                    assertNoHandlers(MainVerticle.READINESS_ADDRESS)

                    withContext(NonCancellable) { vertx.undeploy(id).coAwait() }
                    assertTrue(vertx.deploymentIDs().isEmpty(), "Normal health undeployment must release its deployment")
                    assertNoHandlers(HealthCheckVerticle.DETAILS_ADDRESS)
                    ServerSocket().use { it.bind(InetSocketAddress("127.0.0.1", port)) }
                }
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
                runCatching { vertx.close().coAwait() }.onFailure { failures.add(it) }
                runCatching {
                    if (previousEnvironment == null) System.clearProperty("environment")
                    else System.setProperty("environment", previousEnvironment)
                }.onFailure { failures.add(it) }
                failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
            }
            if (cleanupFailure != null) {
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }

    // 公共校验器应拒绝不可直接匹配的探针路径及路由冲突，同时保留合法字面路径和禁用后的闲置字符串。
    @Test
    fun `public validation requires canonical distinct health literal paths`() {
        val invalidPaths = listOf(
            "", "health", "http://127.0.0.1/health", "/:probe", "/x:y", "/health*",
            "/health?", "/health?query=value", "/health#", "/health#fragment",
            "/./health", "/probe/../health", "/health/.", "/health/..",
            "//health", "/probe//health", "/health%", "/health%2", "/health%GG",
            "/%68ealth", "/%2E", "/health check", "/health\t", "/health\n", "/health\\", "/健康"
        )
        for (field in listOf("path", "readyPath")) {
            for (path in invalidPaths) {
                val health = JsonObject().put("enabled", true)
                    .put("path", "/probe/other").put("readyPath", "/probe/other").put(field, path)
                val errors = ConfigValidator().validate(TaiyiConfig.fromJson(JsonObject().put("health", health))).errors

                assertTrue(errors.any { it.contains("health.$field") },
                    "Enabled health.$field='$path' must produce a field-qualified literal path error, got: $errors")

                val disabledErrors = ConfigValidator().validate(
                    TaiyiConfig.fromJson(JsonObject().put("health", health.copy().put("enabled", false)))).errors
                assertFalse(disabledErrors.any { it.contains("health.") },
                    "Disabled idle health.$field='$path' must not produce health errors, got: $disabledErrors")
            }

            for (path in listOf("/", "/health/", "/v1.health", "/a*b", "/x%2Fy", "/x%3Ay", "/%E5%81%A5%E5%BA%B7")) {
                val health = JsonObject().put("enabled", true)
                    .put("path", "/probe/other").put("readyPath", "/probe/other").put(field, path)
                val config = TaiyiConfig.fromJson(JsonObject().put("health", health))
                val errors = ConfigValidator().validate(config).errors

                assertFalse(errors.any { it.contains("health.") },
                    "Canonical health.$field='$path' must remain a valid distinct literal route, got: $errors")
                assertEquals(path, if (field == "path") config.health.path else config.health.readyPath,
                    "Public configuration parsing must preserve canonical health.$field literally")
            }
        }

        for ((path, readyPath) in listOf("/same" to "/same", "/a" to "/a/", "/a/" to "/a")) {
            val health = JsonObject().put("enabled", true).put("path", path).put("readyPath", readyPath)
            val errors = ConfigValidator().validate(TaiyiConfig.fromJson(JsonObject().put("health", health))).errors

            assertTrue(errors.any { it.contains("health.path") && it.contains("health.readyPath") },
                "Colliding health routes '$path' and '$readyPath' must identify both fields, got: $errors")

            val disabledErrors = ConfigValidator().validate(
                TaiyiConfig.fromJson(JsonObject().put("health", health.copy().put("enabled", false)))).errors
            assertFalse(disabledErrors.any { it.contains("health.") },
                "Disabled idle health route collisions must not produce health errors, got: $disabledErrors")
        }
    }
}
