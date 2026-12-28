package com.wind.taiyi.config

import io.vertx.core.Vertx
import io.vertx.kotlin.coroutines.coAwait
import kotlinx.coroutines.runBlocking
import kotlinx.coroutines.withTimeout
import org.junit.jupiter.api.Assertions.assertAll
import org.junit.jupiter.api.Assertions.assertEquals
import org.junit.jupiter.api.Assertions.assertFalse
import org.junit.jupiter.api.Assertions.assertTrue
import org.junit.jupiter.api.Test
import org.junit.jupiter.api.extension.AnnotatedElementContext
import org.junit.jupiter.api.extension.ExtensionContext
import org.junit.jupiter.api.io.TempDir
import org.junit.jupiter.api.io.TempDirFactory
import org.junit.jupiter.api.parallel.ResourceLock
import org.junit.jupiter.api.parallel.Resources
import org.junit.jupiter.params.ParameterizedTest
import org.junit.jupiter.params.provider.CsvSource
import org.junit.jupiter.params.provider.ValueSource
import java.net.URLClassLoader
import java.net.URLConnection
import java.nio.file.Files
import java.nio.file.Path
import java.util.UUID
import java.util.jar.JarEntry
import java.util.jar.JarOutputStream

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class ConfigLoaderSourcePriorityTest {
    @TempDir(factory = SourcePriorityScratchDirectoryFactory::class)
    lateinit var directory: Path

    @TempDir
    lateinit var jarDirectory: Path

    @Test // 外部早序文件中的跨根配置优先于同一逻辑目录下后序 JAR 默认值。
    fun `external earlier file overrides later packaged defaults across configuration roots`() {
        write(directory, "vertx.yaml", """
            api:
              port: 18081
              jwt:
                secret: external-fixture-literal
              cors:
                allowedOrigins: ['https://console.example', 'https://admin.example']
                allowCredentials: true
            mqtt:
              allowAnonymous: false
              checkAuthorization: true
              tcp:
                port: 18841
                host: 127.0.0.2
            security:
              authorization:
                enabled: true
                defaultPolicy: DENY
              authentication:
                providers: [{ type: memory, config: { marker: external } }]
        """)
        val packaged = mapOf(
            "api.yaml" to """
                api:
                  port: 8080
                  jwt:
                    secret: packaged-fixture-literal
                  cors:
                    allowedOrigins: ['*']
                    allowCredentials: false
            """,
            "mqtt.yaml" to """
                mqtt:
                  allowAnonymous: true
                  checkAuthorization: false
                  maxClientIdLength: 77
                  tcp:
                    port: 1883
                    host: 0.0.0.0
            """,
            "security.yaml" to """
                security:
                  authorization:
                    enabled: false
                    defaultPolicy: ALLOW
                  authentication:
                    providers: [{ type: database, config: { marker: packaged } }]
            """
        )

        withPackagedConfig(packaged) { vertx, logicalDirectory ->
            val config = ConfigLoader.loadConfig(vertx, logicalDirectory)

            assertAll(
                { assertEquals(18081, config.api.port) },
                { assertEquals("external-fixture-literal", config.api.jwt.secret) },
                { assertEquals(listOf("https://console.example", "https://admin.example"), config.api.cors.allowedOrigins) },
                { assertTrue(config.api.cors.allowCredentials) },
                { assertFalse(config.mqtt.allowAnonymous) },
                { assertTrue(config.mqtt.checkAuthorization) },
                { assertEquals(18841, config.mqtt.tcp.port) },
                { assertEquals("127.0.0.2", config.mqtt.tcp.host) },
                { assertTrue(config.security.authorization.enabled) },
                { assertEquals("DENY", config.security.authorization.defaultPolicy) },
                { assertEquals(listOf("memory"), config.security.authentication.providers.map { it.type }) },
                { assertEquals("external", config.security.authentication.providers.single().config["marker"]) },
                { assertEquals(77, config.mqtt.maxClientIdLength, "A selected fallback still supplies missing fields") }
            )
        }
    }

    @ParameterizedTest // 同名外部文件整份遮蔽 JAR 文件，缺失字段不从被遮蔽文件继承。
    @CsvSource("base, false", "base, true", "profile, false", "profile, true")
    fun `external same filename shadows the entire packaged file including malformed content`(
        location: String,
        malformedPackaged: Boolean
    ) {
        val profile = uniqueProfile()
        val name = if (location == "base") "api.yaml" else "$profile/api.yaml"
        write(directory, name, "api:\n  port: 18081\n")
        val packagedYaml = if (malformedPackaged) "api:\n  jwt: [\n" else """
            api:
              port: 8080
              jwt:
                secret: shadowed-fixture-literal
              cors:
                allowedOrigins: ['https://shadowed.example']
        """

        withPackagedConfig(mapOf(name to packagedYaml), profile) { vertx, logicalDirectory ->
            val config = ConfigLoader.loadConfig(vertx, logicalDirectory)

            assertEquals(18081, config.api.port)
            assertEquals("", config.api.jwt.secret, "An omitted sibling uses the DTO default")
            assertEquals(listOf("*"), config.api.cors.allowedOrigins)
        }
    }

    @ParameterizedTest // 任何被选中的坏文件必须报错，后续更高优先级的有效配置不能掩盖它。
    @CsvSource("packaged, base", "packaged, profile", "external, base", "external, profile")
    fun `selected malformed sources fail even when a later external overlay provides valid values`(
        source: String,
        location: String
    ) {
        val profile = uniqueProfile()
        val name = if (location == "base") "mqtt.yaml" else "$profile/mqtt.yaml"
        val malformedYaml = "mqtt:\n  tcp: [\n"
        val packaged = if (source == "packaged") mapOf(name to malformedYaml) else {
            write(directory, name, malformedYaml)
            mapOf(name to "mqtt:\n  tcp:\n    port: 1883\n")
        }
        write(directory, "$profile/security.yaml", "mqtt:\n  tcp:\n    port: 18849\n")

        withPackagedConfig(packaged, profile) { vertx, logicalDirectory ->
            val result = runCatching { ConfigLoader.loadConfig(vertx, logicalDirectory) }

            assertFailureAt("$logicalDirectory/$name", result)
        }
    }

    @ParameterizedTest // JAR profile 仍低于外部基础配置，外部 profile 的优先级最高。
    @ValueSource(booleans = [false, true])
    fun `external base overrides packaged profile and external profile overrides both`(externalProfile: Boolean) {
        val profile = uniqueProfile()
        val packaged = mapOf(
            "mqtt.yaml" to """
                mqtt:
                  tcp:
                    port: 18830
                    host: 127.0.0.3
                api:
                  jwt:
                    issuer: packaged-base
            """,
            "$profile/security.yaml" to """
                mqtt:
                  tcp:
                    port: 18831
                  maxConnections: 123
                api:
                  jwt:
                    issuer: packaged-profile
            """
        )
        write(directory, "vertx.yaml", """
            mqtt:
              tcp:
                port: 18832
                host: 127.0.0.4
        """)
        if (externalProfile) {
            write(directory, "$profile/vertx.yaml", "mqtt:\n  tcp:\n    port: 18833\n")
        }

        withPackagedConfig(packaged, profile) { vertx, logicalDirectory ->
            val config = ConfigLoader.loadConfig(vertx, logicalDirectory)

            assertEquals(if (externalProfile) 18833 else 18832, config.mqtt.tcp.port)
            assertEquals("127.0.0.4", config.mqtt.tcp.host)
            assertEquals(123, config.mqtt.maxConnections)
            assertEquals("packaged-profile", config.api.jwt.issuer)
        }
    }

    @ParameterizedTest // 每层按固定文件名顺序深合并，保留对象兄弟字段并用空数组清空旧数组。
    @ValueSource(strings = ["packaged-base", "packaged-profile", "external-base", "external-profile"])
    fun `each source tier keeps fixed filename order deep siblings and whole array replacement`(tier: String) {
        val profile = uniqueProfile()
        val prefix = if (tier.endsWith("profile")) "$profile/" else ""
        // 故意以反序创建资源，验证优先级与 JAR 条目顺序及文件创建顺序无关。
        val files = linkedMapOf(
            "${prefix}security.yaml" to """
                api:
                  port: 18083
                  jwt:
                    expirationTime: 60001
                  cors:
                    allowedOrigins: []
                mqtt:
                  tcp:
                    port: 18843
                    ssl:
                      keyStore: final-fixture.p12
                security:
                  authentication:
                    providers: []
            """,
            "${prefix}api.yaml" to """
                api:
                  port: 18082
                  jwt:
                    issuer: middle-file
                  cors:
                    allowedOrigins: ['https://middle.example']
                    allowCredentials: true
            """,
            "${prefix}mqtt.yaml" to """
                api:
                  port: 18081
                mqtt:
                  tcp:
                    port: 18841
            """,
            "${prefix}vertx.yaml" to """
                api:
                  port: 18080
                  jwt:
                    secret: first-fixture-literal
                    issuer: first-file
                  cors:
                    allowedOrigins: ['*']
                    allowedMethods: [POST]
                mqtt:
                  tcp:
                    host: 127.0.0.5
                    port: 18840
                    ssl:
                      enabled: true
                      keyStore: first-fixture.p12
                security:
                  authentication:
                    providers: [{ type: memory }]
            """
        )
        val packaged = if (tier.startsWith("packaged")) files else {
            files.forEach { (name, yaml) -> write(directory, name, yaml) }
            emptyMap()
        }

        withPackagedConfig(packaged, profile) { vertx, logicalDirectory ->
            val config = ConfigLoader.loadConfig(vertx, logicalDirectory)

            assertAll(
                { assertEquals(18083, config.api.port) },
                { assertEquals("first-fixture-literal", config.api.jwt.secret) },
                { assertEquals("middle-file", config.api.jwt.issuer) },
                { assertEquals(60001L, config.api.jwt.expirationTime) },
                { assertEquals(emptyList<String>(), config.api.cors.allowedOrigins) },
                { assertEquals(listOf("POST"), config.api.cors.allowedMethods) },
                { assertTrue(config.api.cors.allowCredentials) },
                { assertEquals("127.0.0.5", config.mqtt.tcp.host) },
                { assertEquals(18843, config.mqtt.tcp.port) },
                { assertTrue(config.mqtt.tcp.ssl.enabled) },
                { assertEquals("final-fixture.p12", config.mqtt.tcp.ssl.keyStore) },
                { assertTrue(config.security.authentication.providers.isEmpty()) }
            )
        }
    }

    private fun assertFailureAt(path: String, result: Result<TaiyiConfig>) {
        assertTrue(result.isFailure, "A selected invalid source must fail despite higher priority values")
        val failure = requireNotNull(result.exceptionOrNull())
        assertTrue(failure.message.orEmpty().replace('\\', '/').contains(path),
            "The loading error must identify $path, but was: $failure")
    }

    private fun uniqueProfile(): String = "source-priority-${UUID.randomUUID()}"

    private fun write(directory: Path, name: String, yaml: String) {
        val path = directory.resolve(name)
        Files.createDirectories(path.parent)
        Files.writeString(path, yaml.trimIndent())
    }

    private fun withPackagedConfig(
        packaged: Map<String, String>,
        profile: String = uniqueProfile(),
        test: suspend (Vertx, String) -> Unit
    ) = runBlocking<Unit> {
        val logicalDirectory = Path.of("").toAbsolutePath().relativize(directory).toString().replace('\\', '/')
        val jarPath = jarDirectory.resolve("configuration.jar")
        JarOutputStream(Files.newOutputStream(jarPath)).use { jar ->
            jar.putNextEntry(JarEntry("$logicalDirectory/"))
            jar.closeEntry()
            packaged.keys.map { it.substringBeforeLast('/', "") }.filter { it.isNotEmpty() }.distinct().forEach { parent ->
                jar.putNextEntry(JarEntry("$logicalDirectory/$parent/"))
                jar.closeEntry()
            }
            packaged.forEach { (name, yaml) ->
                jar.putNextEntry(JarEntry("$logicalDirectory/$name"))
                jar.write(yaml.trimIndent().toByteArray(Charsets.UTF_8))
                jar.closeEntry()
            }
        }

        val thread = Thread.currentThread()
        val previousClassLoader = thread.contextClassLoader
        val previousEnvironment = System.getProperty("environment")
        val previousJarCaching = URLConnection.getDefaultUseCaches("jar")
        URLConnection.setDefaultUseCaches("jar", false)
        try {
            URLClassLoader(arrayOf(jarPath.toUri().toURL()), previousClassLoader).use { classLoader ->
                thread.contextClassLoader = classLoader
                try {
                    System.setProperty("environment", profile)
                    val vertx = Vertx.vertx()
                    try {
                        withTimeout(10_000) { test(vertx, logicalDirectory) }
                    } finally {
                        vertx.close().coAwait()
                    }
                } finally {
                    thread.contextClassLoader = previousClassLoader
                }
            }
        } finally {
            URLConnection.setDefaultUseCaches("jar", previousJarCaching)
            if (previousEnvironment == null) System.clearProperty("environment")
            else System.setProperty("environment", previousEnvironment)
        }
    }
}

class SourcePriorityScratchDirectoryFactory : TempDirFactory {
    override fun createTempDirectory(elementContext: AnnotatedElementContext, extensionContext: ExtensionContext): Path {
        val scratchDirectory = Files.createDirectories(Path.of(".scratch").toAbsolutePath())
        return Files.createTempDirectory(scratchDirectory, "loader-source-priority-")
    }
}
