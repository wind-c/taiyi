package com.wind.taiyi.config

import io.vertx.core.Vertx
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.ValueSource
import java.net.URLClassLoader
import java.net.URLConnection
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.jar.JarEntry
import java.util.jar.JarOutputStream

class ConfigLoaderFailureTest {
    @TempDir
    lateinit var configDirectory: Path

    @Test
    fun `missing optional configuration files preserve defaults`() = withVertx { vertx ->
        val config = ConfigLoader.loadConfig(vertx, configDirectory.toString())

        assertEquals(1883, config.mqtt.tcp.port)
        assertEquals(8080, config.api.port)
    }

    @Test
    fun `valid base files and environment overrides still load together`() = withVertx { vertx ->
        Files.writeString(configDirectory.resolve("mqtt.yaml"), "mqtt:\n  tcp:\n    port: 18840\n")
        Files.writeString(configDirectory.resolve("api.yaml"), "api:\n  port: 18081\n")
        Files.writeString(configDirectory.resolve("metrics.yaml"), "metrics:\n  enabled: false\n")
        val environmentDirectory = Files.createDirectories(configDirectory.resolve("loader-failure-test"))
        Files.writeString(environmentDirectory.resolve("mqtt.yaml"), "mqtt:\n  tcp:\n    port: 18842\n")

        val config = ConfigLoader.loadConfig(vertx, configDirectory.toString())

        assertEquals(18842, config.mqtt.tcp.port)
        assertEquals(18081, config.api.port)
        assertFalse(config.metrics.enabled)
    }

    @ParameterizedTest
    @ValueSource(strings = ["base", "environment"])
    fun `malformed existing configuration files fail with their source path`(location: String) = withVertx { vertx ->
        val directory = if (location == "base") configDirectory else {
            Files.writeString(configDirectory.resolve("mqtt.yaml"), "mqtt:\n  tcp:\n    port: 18840\n")
            Files.createDirectories(configDirectory.resolve("loader-failure-test"))
        }
        val invalidFile = directory.resolve("mqtt.yaml")
        Files.writeString(invalidFile, "mqtt:\n  tcp: [\n")

        val result = runCatching { ConfigLoader.loadConfig(vertx, configDirectory.toString()) }

        assertFailureAt(invalidFile, result)
    }

    @Test
    fun `an existing directory at a configuration file path is a loading failure`() = withVertx { vertx ->
        val invalidPath = Files.createDirectory(configDirectory.resolve("mqtt.yaml"))

        val result = runCatching { ConfigLoader.loadConfig(vertx, configDirectory.toString()) }

        assertFailureAt(invalidPath, result)
    }

    @Test
    fun `external validated loading does not replace a malformed file with defaults`() = withVertx { vertx ->
        Files.writeString(configDirectory.resolve("api.yaml"),
            "api:\n  jwt:\n    secret: loader-failure-test-secret-at-least-32-characters\n")
        val invalidFile = configDirectory.resolve("mqtt.yaml")
        Files.writeString(invalidFile, "mqtt:\n  tcp: [\n")

        val result = runCatching { ConfigLoader.loadAndValidateExternalConfig(vertx) }

        assertFailureAt(invalidFile, result)
    }

    @ParameterizedTest
    @ValueSource(booleans = [false, true])
    fun `classpath jar configuration is loaded and malformed content fails`(malformed: Boolean) {
        val resourceDirectory = "loader-classpath-${UUID.randomUUID()}"
        val resourcePath = "$resourceDirectory/mqtt.yaml"
        val jarPath = configDirectory.resolve("configuration.jar")
        val yaml = if (malformed) "mqtt:\n  tcp: [\n" else "mqtt:\n  tcp:\n    port: 18843\n"
        JarOutputStream(Files.newOutputStream(jarPath)).use { jar ->
            jar.putNextEntry(JarEntry("$resourceDirectory/"))
            jar.closeEntry()
            jar.putNextEntry(JarEntry(resourcePath))
            jar.write(yaml.toByteArray(Charsets.UTF_8))
            jar.closeEntry()
        }

        val thread = Thread.currentThread()
        val previousClassLoader = thread.contextClassLoader
        val previousJarCaching = URLConnection.getDefaultUseCaches("jar")
        // Let Vert.x close this temporary jar instead of retaining it in the JDK URL cache.
        URLConnection.setDefaultUseCaches("jar", false)
        try {
            URLClassLoader(arrayOf(jarPath.toUri().toURL()), previousClassLoader).use { classLoader ->
                thread.contextClassLoader = classLoader
                try {
                    withVertx { vertx ->
                        val result = runCatching { ConfigLoader.loadConfig(vertx, resourceDirectory) }

                        if (malformed) {
                            assertFailureAt(Path.of(resourcePath), result)
                        } else {
                            assertEquals(18843, result.getOrThrow().mqtt.tcp.port)
                        }
                    }
                } finally {
                    thread.contextClassLoader = previousClassLoader
                }
            }
        } finally {
            URLConnection.setDefaultUseCaches("jar", previousJarCaching)
        }
    }

    private fun assertFailureAt(path: Path, result: Result<TaiyiConfig>) {
        assertTrue(result.isFailure, "An existing invalid source must not be replaced by defaults")
        val failure = requireNotNull(result.exceptionOrNull())
        assertTrue(failure.message.orEmpty().replace('\\', '/').contains(path.toString().replace('\\', '/')),
            "The loading error must identify $path, but was: $failure")
    }

    private fun withVertx(test: suspend (Vertx) -> Unit) = runBlocking<Unit> {
        val vertx = Vertx.vertx()
        val properties = mapOf(
            "config.dir" to configDirectory.toString(),
            "environment" to "loader-failure-test"
        )
        val previous = properties.mapValues { (name, _) -> System.getProperty(name) }
        try {
            properties.forEach { (name, value) -> System.setProperty(name, value) }
            withTimeout(5_000) { test(vertx) }
        } finally {
            previous.forEach { (name, value) ->
                if (value == null) System.clearProperty(name) else System.setProperty(name, value)
            }
            vertx.close().coAwait()
        }
    }
}
