package com.wind.taiyi.config

import io.vertx.core.Vertx
import io.vertx.core.VertxOptions
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.Arguments
import org.junit.jupiter.params.provider.MethodSource
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files
import java.nio.file.Path

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class StorageStartupValidationTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest // 验证 Application 使用的真实加载入口拒绝两种模式、两个字段的 Hazelcast 配置。
    @MethodSource("unsupportedProviders")
    fun `validated loading rejects Hazelcast configuration`(clustered: Boolean, field: String) {
        val json = validConfigJson(clustered)
        if (field == "vertx.storageType") json.getJsonObject("vertx").put("storageType", "HaZeLcAsT")
        else json.getJsonObject("vertx").getJsonObject("cluster").put("clusterManager", "HaZeLcAsT")

        withConfig(json) { vertx ->
            val failure = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }.exceptionOrNull()

            assertTrue(failure is IllegalStateException, "Validated loading must reject unsupported providers")
            assertTrue(failure?.message.orEmpty().contains(field), "The failure must identify $field")
        }
    }

    @ParameterizedTest // 合并后的活动缓存配置必须接受同样的名称校验，不能只在直接 DTO 测试中生效。
    @ValueSource(booleans = [false, true])
    fun `validated loading rejects an active cache alias`(clustered: Boolean) {
        val section = if (clustered) "igniteCluster" else "igniteStandalone"
        val json = validConfigJson(clustered).put(section, JsonObject().put("cacheConfiguration",
            JsonObject().put("sessions", JsonObject().put("name", "SUBSCRIBE_ACL"))))

        withConfig(json) { vertx ->
            val failure = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }.exceptionOrNull()

            assertTrue(failure is IllegalStateException, "Validated loading must reject an active cache alias")
            assertTrue(failure?.message.orEmpty().contains("$section.cacheConfiguration"))
        }
    }

    @ParameterizedTest // 合法的最小配置经真实文件加载后，仍使用领域默认名且不依赖 packaged 配置兜底。
    @ValueSource(booleans = [false, true])
    fun `validated loading accepts Ignite with missing cache blocks`(clustered: Boolean) {
        withConfig(validConfigJson(clustered)) { vertx ->
            val config = ConfigLoader.loadAndValidateExternalConfig(vertx)
            val caches = if (clustered) config.igniteCluster.cacheConfiguration else config.igniteStandalone.cacheConfiguration

            assertEquals("SESSIONS", caches.sessions.name)
            assertEquals("SUBSCRIBE_ACL", caches.subscribeAcl.name)
        }
    }

    // 真实加载入口应拒绝启用的未知模式，同时接受合法模式和禁用后的闲置模式并保留原文。
    @Test
    fun `validated loading enforces enabled cluster modes and preserves accepted literal modes`() {
        for (mode in listOf("unknown", "FULL", "")) {
            val json = validConfigJson(true)
            json.getJsonObject("vertx").getJsonObject("cluster").put("clusterMode", mode)
            withConfig(json) { vertx ->
                val failure = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }.exceptionOrNull()
                    ?: throw AssertionError("Validated loading must reject enabled vertx.cluster.clusterMode='$mode'")
                if (failure.javaClass != IllegalStateException::class.java || failure.cause != null || failure.suppressed.isNotEmpty()) {
                    throw failure
                }
                assertEquals("Invalid configuration: [vertx.cluster.clusterMode must be full or sharding]", failure.message,
                    "Validated loading must report only the field-qualified cluster mode failure")
            }
        }

        val acceptedModes = listOf(false to "unknown", false to "FULL", false to "", true to "full", true to "sharding")
        for ((clustered, mode) in acceptedModes) {
            val json = validConfigJson(clustered)
            json.getJsonObject("vertx").getJsonObject("cluster").put("clusterMode", mode)
            withConfig(json) { vertx ->
                val config = ConfigLoader.loadAndValidateExternalConfig(vertx)

                assertEquals(clustered, config.vertx.cluster.enabled)
                assertEquals(mode, config.vertx.cluster.clusterMode, "Accepted cluster modes must retain their literal value")
            }
        }
    }

    private fun validConfigJson(clustered: Boolean): JsonObject = JsonObject()
        .put("api", JsonObject().put("jwt", JsonObject().put("secret", "a".repeat(32))))
        .put("vertx", JsonObject().put("storageType", "Ignite")
            .put("cluster", JsonObject().put("enabled", clustered).put("clusterManager", "Ignite")))

    private fun withConfig(json: JsonObject, test: suspend (Vertx) -> Unit) = runBlocking<Unit> {
        Files.writeString(directory.resolve("vertx.yaml"), json.encode())
        val overrides = mapOf("config.dir" to directory.toString(), "environment" to "development")
        val previous = overrides.mapValues { (name, _) -> System.getProperty(name) }
        val vertx = Vertx.vertx(VertxOptions().setEventLoopPoolSize(1).setWorkerPoolSize(2))
        try {
            overrides.forEach { (name, value) -> System.setProperty(name, value) }
            withTimeout(10_000) { test(vertx) }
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

    companion object {
        @JvmStatic
        fun unsupportedProviders(): List<Arguments> = listOf(false, true).flatMap { clustered ->
            listOf("vertx.cluster.clusterManager", "vertx.storageType").map { Arguments.of(clustered, it) }
        }
    }
}
