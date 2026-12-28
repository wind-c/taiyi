package com.wind.taiyi.config

import io.vertx.core.Vertx
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.nio.file.Files
import java.nio.file.Path

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class ConfigLoaderOverlayTest {
    @TempDir
    lateinit var directory: Path

    @ParameterizedTest // 基础文件与 profile 的局部覆盖均应保留 MQTT 鉴权及 TLS 的兄弟字段。
    @ValueSource(strings = ["base", "profile"])
    fun `partial overlays preserve mqtt authentication and nested tls settings`(location: String) = withVertx { vertx ->
        write(directory, "mqtt.yaml", """
            mqtt:
              allowAnonymous: false
              checkAuthorization: true
              tcp:
                host: 127.0.0.2
                port: 18840
                ssl:
                  enabled: true
                  keyStore: broker.p12
                  clientAuth: REQUIRED
              websocket:
                path: /secure-mqtt
        """)
        val overlayDirectory = if (location == "base") directory else Files.createDirectory(directory.resolve(PROFILE))
        write(overlayDirectory, "security.yaml", """
            mqtt:
              tcp:
                port: 18842
        """)

        val config = ConfigLoader.loadConfig(vertx, directory.toString())

        assertEquals(18842, config.mqtt.tcp.port)
        assertEquals("127.0.0.2", config.mqtt.tcp.host)
        assertFalse(config.mqtt.allowAnonymous)
        assertTrue(config.mqtt.checkAuthorization)
        assertTrue(config.mqtt.tcp.ssl.enabled)
        assertEquals("broker.p12", config.mqtt.tcp.ssl.keyStore)
        assertEquals("REQUIRED", config.mqtt.tcp.ssl.clientAuth)
        assertEquals("/secure-mqtt", config.mqtt.websocket.path)
    }

    @ParameterizedTest // 数组按覆盖值整体替换，显式空数组清空基础配置。
    @CsvSource("base, false", "base, true", "profile, false", "profile, true")
    fun `overlay arrays replace base arrays and empty arrays clear them`(location: String, empty: Boolean) = withVertx { vertx ->
        write(directory, "api.yaml", """
            api:
              cors:
                allowedOrigins: ['*']
                allowedMethods: [POST]
                allowCredentials: true
            security:
              authentication:
                providers: [{ type: database, config: { marker: base } }]
        """)
        val overlayDirectory = if (location == "base") directory else Files.createDirectory(directory.resolve(PROFILE))
        val origins = if (empty) "[]" else "['https://console.example']"
        val providers = if (empty) "[]" else "[{ type: memory, config: { marker: replacement } }]"
        write(overlayDirectory, "security.yaml", """
            api:
              cors:
                allowedOrigins: $origins
            security:
              authentication:
                providers: $providers
        """)

        val config = ConfigLoader.loadConfig(vertx, directory.toString())

        assertEquals(if (empty) emptyList<String>() else listOf("https://console.example"), config.api.cors.allowedOrigins)
        assertEquals(listOf("POST"), config.api.cors.allowedMethods)
        assertTrue(config.api.cors.allowCredentials)
        assertEquals(if (empty) emptyList<String>() else listOf("memory"), config.security.authentication.providers.map { it.type })
        if (!empty) assertEquals("replacement", config.security.authentication.providers.single().config["marker"])
    }

    private fun write(directory: Path, name: String, yaml: String) {
        Files.writeString(directory.resolve(name), yaml.trimIndent())
    }

    private fun withVertx(test: suspend (Vertx) -> Unit) = runBlocking<Unit> {
        val previousEnvironment = System.getProperty("environment")
        val vertx = Vertx.vertx()
        try {
            System.setProperty("environment", PROFILE)
            withTimeout(10_000) { test(vertx) }
        } finally {
            if (previousEnvironment == null) System.clearProperty("environment")
            else System.setProperty("environment", previousEnvironment)
            vertx.close().coAwait()
        }
    }

    companion object {
        private const val PROFILE = "loader-overlay-test"
    }
}
