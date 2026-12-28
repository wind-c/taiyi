package com.wind.taiyi.config

import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertNull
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
class ConfigLoaderPlaceholderTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest // 基础文件和 profile 均支持系统属性覆盖占位符默认值。
    @ValueSource(strings = ["base", "profile"])
    fun `system properties override placeholder defaults in base and profile files`(location: String) {
        val variable = uniqueVariable()
        withVertx(mapOf(variable to "broker:29092")) { vertx ->
            val sourceDirectory = if (location == "base") directory else Files.createDirectory(directory.resolve(PROFILE))
            Files.writeString(sourceDirectory.resolve("integrations.yaml"), """
                integrations:
                  kafka:
                    bootstrapServers: '${'$'}{$variable:localhost:9092}'
            """.trimIndent())

            val config = ConfigLoader.loadConfig(vertx, directory.toString())

            assertEquals("broker:29092", config.integrations.kafka.bootstrapServers)
        }
    }

    @Test // 环境变量优先于同名系统属性及默认值。
    fun `environment variables override conflicting system properties and defaults`() {
        val environmentPath = requireNotNull(System.getenv("PATH"))
        withVertx(mapOf("PATH" to "loader-property-path")) { vertx ->
            Files.writeString(directory.resolve("integrations.yaml"), """
                integrations:
                  database:
                    password: '${'$'}{PATH:loader-default-path}'
            """.trimIndent())

            val config = ConfigLoader.loadConfig(vertx, directory.toString())

            assertEquals(environmentPath, config.integrations.database.password)
        }
    }

    @Test // 区分缺失变量与显式空默认值，并保留 URL 默认值中的冒号。
    fun `missing variables distinguish empty defaults from unresolved placeholders and retain url colons`() = withVertx { vertx ->
        val variable = uniqueVariable()
        Files.writeString(directory.resolve("integrations.yaml"), """
            integrations:
              database:
                url: '${'$'}{$variable:jdbc:postgresql://localhost:5432/taiyi}'
                username: '${'$'}{$variable}'
                password: '${'$'}{$variable:}'
        """.trimIndent())

        val config = ConfigLoader.loadConfig(vertx, directory.toString())

        assertEquals("jdbc:postgresql://localhost:5432/taiyi", config.integrations.database.url)
        assertEquals("${'$'}{$variable}", config.integrations.database.username)
        assertEquals("", config.integrations.database.password)
    }

    @ParameterizedTest // 空字符串、数字及布尔外观的注入文本仍保留字符串类型。
    @ValueSource(strings = ["", "00123", "false"])
    fun `system property values including empty text stay strings and take precedence over defaults`(value: String) {
        val variable = uniqueVariable()
        withVertx(mapOf(variable to value)) { vertx ->
            Files.writeString(directory.resolve("integrations.yaml"), """
                integrations:
                  database:
                    username: '${'$'}{$variable}'
                    password: '${'$'}{$variable:fallback}'
            """.trimIndent())

            val config = ConfigLoader.loadConfig(vertx, directory.toString())

            assertEquals(value, config.integrations.database.username)
            assertEquals(value, config.integrations.database.password)
        }
    }

    @Test // 递归展开对象和数组内的字符串，保留数字、布尔及 null。
    fun `placeholder expansion reaches nested objects and arrays without changing literal types`() {
        val variable = uniqueVariable()
        withVertx(mapOf(variable to "production")) { vertx ->
            Files.writeString(directory.resolve("metrics.yaml"), """
                metrics:
                  enabled: false
                  port: 19090
                  registries: ['prefix-${'$'}{$variable}-${'$'}{$variable}']
                  exporters:
                    - type: graphite
                      auth:
                        user: '${'$'}{$variable}'
                        headers: ['env=${'$'}{$variable}']
                      retries: 3
                      enabled: false
                      optional: null
            """.trimIndent())

            val config = ConfigLoader.loadConfig(vertx, directory.toString())

            assertFalse(config.metrics.enabled)
            assertEquals(19090, config.metrics.port)
            assertEquals(listOf("prefix-production-production"), config.metrics.registries)
            val exporter = config.metrics.exporters.single()
            val auth = JsonObject(exporter.config).getJsonObject("auth")
            assertEquals("production", auth.getString("user"))
            assertEquals(listOf("env=production"), auth.getJsonArray("headers").list)
            assertEquals(3, exporter.config["retries"])
            assertEquals(false, exporter.config["enabled"])
            assertNull(exporter.config["optional"])
        }
    }

    @Test // 注入值按字面量替换，不再递归展开或重新解析 YAML。
    fun `replacement values stay literal without recursive expansion or yaml interpretation`() {
        val variable = uniqueVariable()
        val literal = "token-${'$'}{UNEXPANDED}: \\path\\${'$'}1\nfalse"
        withVertx(mapOf(variable to literal)) { vertx ->
            Files.writeString(directory.resolve("integrations.yaml"), """
                integrations:
                  database:
                    password: '${'$'}{$variable}'
            """.trimIndent())

            val config = ConfigLoader.loadConfig(vertx, directory.toString())

            assertEquals(literal, config.integrations.database.password)
        }
    }

    private fun uniqueVariable(): String = "TAIYI_LOADER_TEST_${UUID.randomUUID().toString().replace('-', '_')}"

    private fun withVertx(properties: Map<String, String> = emptyMap(), test: suspend (Vertx) -> Unit) = runBlocking<Unit> {
        val overrides = properties + ("environment" to PROFILE)
        val previous = overrides.mapValues { (name, _) -> System.getProperty(name) }
        val vertx = Vertx.vertx()
        try {
            overrides.forEach { (name, value) -> System.setProperty(name, value) }
            withTimeout(10_000) { test(vertx) }
        } finally {
            previous.forEach { (name, value) ->
                if (value == null) System.clearProperty(name) else System.setProperty(name, value)
            }
            vertx.close().coAwait()
        }
    }

    companion object {
        private const val PROFILE = "loader-placeholder-test"
    }
}
