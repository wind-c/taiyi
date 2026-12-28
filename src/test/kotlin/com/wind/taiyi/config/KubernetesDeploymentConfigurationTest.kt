package com.wind.taiyi.config

import io.vertx.config.ConfigRetriever
import io.vertx.config.ConfigRetrieverOptions
import io.vertx.config.ConfigStoreOptions
import io.vertx.core.Vertx
import io.vertx.core.json.JsonObject
import io.vertx.kotlin.coroutines.coAwait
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
import java.nio.file.Files
import java.nio.file.Path

@ResourceLock(Resources.SYSTEM_PROPERTIES)
class KubernetesDeploymentConfigurationTest {
    @TempDir
    lateinit var directory: Path

    // 原样投影仓库 ConfigMap，并通过公共加载及校验入口验证严格生产配置。
    @Test
    fun `projected Kubernetes ConfigMap loads its declared production cluster and secure listeners`() = runBlocking {
        val overrides = mapOf(
            "environment" to "production",
            "config.dir" to directory.toString(),
            "NODE_ID" to "kubernetes-config-node",
            "CLUSTER_HOST" to "192.0.2.20",
            "JWT_SECRET" to "kubernetes-configuration-test-jwt-secret-at-least-32-characters",
            "KEYSTORE_PASSWORD" to "kubernetes-test-keystore-password",
            "TRUSTSTORE_PASSWORD" to "kubernetes-test-truststore-password"
        )
        val previous = overrides.mapValues { (name, _) -> System.getProperty(name) }
        fun injected(name: String): String = System.getenv(name) ?: overrides.getValue(name)

        var vertx: Vertx? = null
        var retriever: ConfigRetriever? = null
        var primaryFailure: Throwable? = null
        try {
            overrides.forEach { (name, value) -> System.setProperty(name, value) }
            val runtime = Vertx.vertx().also { vertx = it }
            withTimeout(10_000) {
                val store = ConfigStoreOptions()
                    .setType("file")
                    .setFormat("yaml")
                    .setConfig(JsonObject().put("path", Path.of("k8s", "configmap.yaml").toAbsolutePath().toString()))
                val manifestRetriever = ConfigRetriever.create(runtime,
                    ConfigRetrieverOptions().setScanPeriod(0).addStore(store)).also { retriever = it }
                val data = requireNotNull(manifestRetriever.config.coAwait().getJsonObject("data")) {
                    "The repository Kubernetes ConfigMap must contain projected configuration files"
                }
                data.fieldNames().forEach { name ->
                    val target = directory.resolve(name).normalize()
                    require(target.parent == directory.normalize()) { "ConfigMap files must project directly into the config directory" }
                    Files.writeString(target, requireNotNull(data.getString(name)))
                }

                val config = ConfigLoader.loadConfig(runtime, requireNotNull(System.getProperty("config.dir")))

                assertTrue(config.vertx.cluster.enabled,
                    "Projected Kubernetes configuration must enable its declared Ignite-backed cluster")
                assertEquals(8080, config.api.port, "The Kubernetes Service API port must be effective in loaded configuration")
                assertEquals("ignite", config.vertx.storageType)
                assertTrue(config.vertx.cluster.clusterManager.equals("ignite", ignoreCase = true))
                assertEquals(injected("NODE_ID"), config.vertx.cluster.nodeId)
                assertEquals("0.0.0.0", config.vertx.eventBus.host)
                assertEquals(5701, config.vertx.eventBus.port)
                assertEquals(injected("CLUSTER_HOST"), config.vertx.eventBus.clusterPublicHost)
                assertEquals(5701, config.vertx.eventBus.clusterPublicPort)

                assertFalse(config.mqtt.allowAnonymous)
                assertTrue(config.mqtt.checkAuthorization)
                assertTrue(config.api.jwt.secret == injected("JWT_SECRET"),
                    "The API JWT configuration must receive the supplied Secret")
                for ((path, ssl) in listOf("mqtt.tcp.ssl" to config.mqtt.tcp.ssl,
                    "mqtt.websocket.ssl" to config.mqtt.websocket.ssl, "api.ssl" to config.api.ssl)) {
                    assertTrue(ssl.enabled, "$path must be enabled in production")
                    assertTrue(ssl.keyStore.isNotBlank() && !ssl.keyStore.contains("\${"),
                        "$path.keyStore must identify the mounted certificate material")
                    assertTrue(ssl.keyStorePassword == injected("KEYSTORE_PASSWORD"),
                        "$path.keyStorePassword must receive the supplied Secret")
                    if (ssl.trustStore.isNotBlank()) {
                        assertFalse(ssl.trustStore.contains("\${"), "$path.trustStore must not contain an unresolved placeholder")
                        assertTrue(ssl.trustStorePassword == injected("TRUSTSTORE_PASSWORD"),
                            "$path.trustStorePassword must receive the supplied Secret")
                    }
                }

                assertTrue(config.health.enabled)
                assertEquals(8082, config.health.port)
                assertEquals("/health", config.health.path)
                assertEquals("/ready", config.health.readyPath)
                assertEquals(3000, config.health.timeoutMs)
                assertEquals(0, config.health.cacheSeconds)
                assertFalse(config.health.detailedOutput)
                ConfigLoader.validateConfig(config)
            }
        } catch (failure: Throwable) {
            primaryFailure = failure
            throw failure
        } finally {
            val cleanupFailure = withContext(NonCancellable) {
                val failures = mutableListOf<Throwable>()
                runCatching { withTimeout(10_000) { retriever?.close()?.coAwait() } }.onFailure { failures.add(it) }
                runCatching { withTimeout(10_000) { vertx?.close()?.coAwait() } }.onFailure { failures.add(it) }
                previous.forEach { (name, value) ->
                    runCatching {
                        if (value == null) System.clearProperty(name) else System.setProperty(name, value)
                    }.onFailure { failures.add(it) }
                }
                failures.firstOrNull()?.apply { failures.drop(1).forEach { addSuppressed(it) } }
            }
            if (cleanupFailure != null) {
                primaryFailure?.addSuppressed(cleanupFailure) ?: throw cleanupFailure
            }
        }
    }
}
